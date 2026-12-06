"""Load the practice-management API into Delta tables, driven by config.yaml.

    python loader.py            incremental where the endpoint supports it
    python loader.py --full     re-read everything and flag rows the source no longer has

Output goes to data/: raw/ (every response as received), tables/ (Delta), reports/ (one per run).
"""
import argparse
import datetime as dt
import hashlib
import json
import os
import sys
import time
from collections import Counter
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.compute as pc
import requests
import yaml
from deltalake import DeltaTable

UTC = dt.timezone.utc
MAX_ATTEMPTS = 6
MAX_PASSES = 3

TYPES = {
    "string": pa.string(),
    "int": pa.int64(),
    "bool": pa.bool_(),
    "money": pa.decimal128(12, 2),
    "list": pa.list_(pa.string()),
    "timestamp": pa.timestamp("us", tz="UTC"),
    "local_date": pa.date32(),
    "local_month": pa.string(),
}
# Columns the loader adds to every table.
META = {
    "_extra": pa.string(),           # JSON of fields the config does not map
    "_issues": pa.list_(pa.string()),  # what we are unsure about in this row
    "_raw_file": pa.string(),        # the response this version of the row came from
    "_loaded_at": TYPES["timestamp"],
    "_missing_since": TYPES["timestamp"],  # set when a full read no longer contains the row
    "_hash": pa.string(),
}


class LoadError(Exception):
    """The source broke an assumption we rely on; nothing is written for the endpoint."""


# --- fetching ---------------------------------------------------------------

class Api:
    """GET with retries. Saves every response body, including failures, before parsing it."""

    def __init__(self, cfg, raw_dir, run_id):
        key = os.environ.get(cfg["auth"]["env_var"])
        if not key:
            sys.exit(f"Set {cfg['auth']['env_var']} first.")
        self.base = cfg["base_url"]
        self.session = requests.Session()
        self.session.headers[cfg["auth"]["header"]] = key
        self.raw_dir, self.run_id = raw_dir, run_id

    def get(self, name, path, params, rep):
        folder = self.raw_dir / name / self.run_id
        folder.mkdir(parents=True, exist_ok=True)
        for attempt in range(1, MAX_ATTEMPTS + 1):
            rep["fetched"]["requests"] += 1
            file = None
            entry = {"at": now().isoformat(), "path": path, "params": params}
            wait = min(2 ** (attempt - 1), 30)
            try:
                r = self.session.get(self.base + path, params=params, timeout=30)
                file = folder / f"{rep['fetched']['requests']:05d}_{r.status_code}.json"
                file.write_bytes(r.content)
                problem = f"HTTP {r.status_code}"
                entry.update(status=r.status_code, file=file.name)
                if r.status_code == 200:
                    try:
                        # Decimal keeps fees exact.
                        return json.loads(r.content, parse_float=Decimal), file
                    except ValueError:
                        problem = "invalid JSON"
                elif r.status_code != 429 and r.status_code < 500:
                    raise LoadError(f"{problem} from {path}: {r.text[:200]}")
                if r.headers.get("Retry-After", "").isdigit():
                    wait = int(r.headers["Retry-After"])
            except requests.RequestException as e:
                problem = type(e).__name__
                entry["error"] = str(e)
            finally:
                with open(folder / "requests.jsonl", "a", encoding="utf-8") as f:
                    f.write(json.dumps(entry) + "\n")
            if attempt < MAX_ATTEMPTS:
                rep["retried"][problem] += 1
                time.sleep(wait)
        raise LoadError(f"{path} still failing after {MAX_ATTEMPTS} attempts: {problem}")


def pages(api, name, ep, params, rep):
    """Yield (records, raw file) until the source has no more rows."""
    paging = ep.get("pagination")
    params = dict(params)
    if paging:
        params["limit"] = paging["limit"]
    seen_cursors = set()
    while True:
        body, file = api.get(name, ep["path"], params, rep)
        rows = body.get("data") if isinstance(body, dict) else None
        if not isinstance(rows, list):
            raise LoadError(f"no `data` list in {file.name}")
        rep["fetched"]["pages"] += 1
        rep["fetched"]["rows"] += len(rows)
        yield rows, file
        if not paging or not rows:
            return
        if paging["next_field"] not in body and len(rows) >= body.get("page_size", paging["limit"]):
            raise LoadError(f"full page but no `{paging['next_field']}` in {file.name}; would truncate")
        cursor = body.get(paging["next_field"])
        if not cursor:
            return
        if cursor in seen_cursors:
            raise LoadError(f"cursor repeated while still returning rows ({file.name})")
        seen_cursors.add(cursor)
        params[paging["param"]] = cursor


def pull(api, name, ep, params, cfg, rep):
    """Read all pages and return the newest version of each row, keyed by id.

    Cursors are offsets into a list sorted by updated_at. If a row we already read is updated
    mid-read it moves to the end and everything after it shifts up by one, so a row is skipped.
    The tell is the same id coming back with a different updated_at; when that happens, read again.
    """
    version = (ep.get("incremental") or {}).get("field")
    latest = {}
    for _ in range(MAX_PASSES):
        seen, moved = {}, 0
        for records, file in pages(api, name, ep, params, rep):
            keyless = sum(not rec.get(ep["key"]) for rec in records)
            if keyless and keyless == len(records):
                raise LoadError(f"no row in {file.name} has `{ep['key']}`; renamed at source?")
            if keyless:
                rep["went_wrong"].append(f"{keyless} rows without `{ep['key']}` not loaded, see {file.name}")
            for rec in records:
                key = rec.get(ep["key"])
                if not key:
                    continue
                if key in seen:
                    rep["fetched"]["duplicates"] += 1
                    moved += seen[key] != rec.get(version)
                seen[key] = rec.get(version)
                row = to_row(rec, file.relative_to(api.raw_dir).as_posix(), ep, cfg)
                old = latest.get(key)
                if not (old and version and old[version] and row[version] and row[version] < old[version]):
                    latest[key] = row
        if not moved:
            return latest
        rep["retried"]["rows changed during paging, read again"] += 1
    rep["went_wrong"].append("source kept changing while paging; run --full when it is quiet")
    return latest


# --- typing -----------------------------------------------------------------

def now():
    return dt.datetime.now(UTC)


def parse_time(value, cfg):
    """Return (aware datetime, True if the timezone had to be assumed)."""
    value = str(value).strip()
    try:
        t = dt.datetime.fromisoformat(value[:-1] + "+00:00" if value[-1:] in "Zz" else value)
    except ValueError:
        for fmt in cfg["datetime_formats"]:
            try:
                t = dt.datetime.strptime(value, fmt)
                break
            except ValueError:
                continue
        else:
            raise
    if t.tzinfo:
        return t, False
    return t.replace(tzinfo=ZoneInfo(cfg["local_timezone"])), True


def convert(value, kind, cfg):
    """Return (typed value, issue or None). Raises ValueError rather than guess."""
    if kind in ("timestamp", "local_date", "local_month"):
        t, assumed = parse_time(value, cfg)
        local = t.astimezone(ZoneInfo(cfg["local_timezone"]))
        if kind == "local_date":
            return local.date(), None
        if kind == "local_month":
            return local.strftime("%Y-%m"), None
        return t.astimezone(UTC), "timezone assumed" if assumed else None
    if kind == "money":
        amount = Decimal(str(value))
        cents = amount.quantize(Decimal("0.01")) if amount.is_finite() else None
        if cents is None or amount != cents:
            raise ValueError(value)
        return cents, None  # 95, 95.0 and "95.00" are the same fee, so the row is not "changed"
    if kind == "int":
        return int(str(value)), None
    if kind == "bool" and not isinstance(value, bool):
        raise ValueError(value)
    if kind == "list":
        if not isinstance(value, list):
            raise ValueError(value)
        return [str(v) for v in value], None
    if kind == "string" and isinstance(value, (dict, list)):
        raise ValueError(value)
    return (str(value) if kind == "string" else value), None


def dig(rec, path):
    for part in path.split("."):
        rec = rec.get(part) if isinstance(rec, dict) else None
    return rec


def to_row(rec, raw_file, ep, cfg):
    """Map one API record to a typed row. A value we cannot read becomes null plus an issue."""
    row, issues = {}, []
    for col, spec in ep["columns"].items():
        sources = spec.get("from", [col])
        value = next((v for v in (dig(rec, p) for p in sources) if v is not None), None)
        row[col] = None
        if value is None:
            if spec.get("required"):
                present = any(p.split(".")[0] in rec for p in sources)
                issues.append(f"{col}: {'missing' if present else 'field absent'}")
            continue
        try:
            row[col], issue = convert(value, spec["type"], cfg)
            if issue:
                issues.append(f"{col}: {issue}")
        except (ValueError, ArithmeticError):
            issues.append(f"{col}: unreadable")
    mapped = {p for c, s in ep["columns"].items() for p in s.get("from", [c])}
    extra = {}
    for k, v in rec.items():
        if k in mapped:
            continue
        if isinstance(v, dict):
            extra.update({f"{k}.{k2}": v2 for k2, v2 in v.items() if f"{k}.{k2}" not in mapped})
        else:
            extra[k] = v
    row["_extra"] = json.dumps(extra, sort_keys=True, default=str) if extra else None
    row["_issues"] = issues
    row["_hash"] = hashlib.sha256(json.dumps(row, sort_keys=True, default=str).encode()).hexdigest()
    row["_raw_file"], row["_loaded_at"], row["_missing_since"] = raw_file, now(), None
    return row


# --- writing ----------------------------------------------------------------

def read(path, columns):
    return DeltaTable(str(path)).to_pyarrow_table(columns=columns, engine="datafusion")


def check(rows, ep, cfg, rep):
    """Sort issues into "unsure" and "wrong"; stop if a required field is unusable in too many rows."""
    for issue, n in Counter(i for r in rows for i in r["_issues"]).items():
        if issue.endswith(("field absent", "unreadable")):
            rep["went_wrong"].append(f"{issue} in {n} of {len(rows)} rows")
        else:
            rep["unsure_about"][issue] = n
    unmapped = sorted({k for r in rows if r["_extra"] for k in json.loads(r["_extra"])})
    if unmapped:
        rep["went_wrong"].append(f"fields not in config, kept in _extra: {unmapped}")
    for col, spec in ep["columns"].items():
        bad = {f"{col}: field absent", f"{col}: unreadable"}
        supplied = [r for r in rows if f"{col}: missing" not in r["_issues"]]
        unusable = sum(bool(bad & set(r["_issues"])) for r in supplied)
        if spec.get("required") and supplied and 100 * unusable / len(supplied) > cfg["max_unusable_pct"]:
            raise LoadError(f"`{col}` is unusable in {unusable} of {len(supplied)} rows; changed at source? Nothing written")


def write(path, rows, ep, full, cfg, rep):
    schema = pa.schema([(c, TYPES[s["type"]]) for c, s in ep["columns"].items()] + list(META.items()))
    key, version = ep["key"], (ep.get("incremental") or {}).get("field")
    if not DeltaTable.is_deltatable(str(path)):
        part = ep.get("partition_by")
        # Change data feed keeps every earlier version of a row queryable.
        DeltaTable.create(str(path), schema, partition_by=[part] if part else None,
                          configuration={"delta.enableChangeDataFeed": "true"})
    table = DeltaTable(str(path))

    if full:
        live = [r[key] for r in read(path, [key, "_missing_since"]).to_pylist() if r["_missing_since"] is None]
        gone = [k for k in live if k not in rows]
        if live and 100 * len(gone) / len(live) > cfg["max_missing_pct"]:
            raise LoadError(f"full read is missing {len(gone)} of {len(live)} known rows; nothing written")
        rep["written"]["marked_missing"] = len(gone)

    changed = "(s._hash <> t._hash OR t._missing_since IS NOT NULL)"
    if version and not full:  # a daily run never goes back to an older version; --full trusts the source
        changed += f" AND (s.{version} >= t.{version} OR s.{version} IS NULL OR t.{version} IS NULL)"
    if rows:
        merge = (table.merge(pa.Table.from_pylist(list(rows.values()), schema=schema),
                             predicate=f"t.{key} = s.{key}", source_alias="s", target_alias="t",
                             merge_schema=True)
                 .when_matched_update_all(predicate=changed)
                 .when_not_matched_insert_all())
        if full:
            merge = merge.when_not_matched_by_source_update(
                updates={"_missing_since": f"to_timestamp('{now().isoformat()}')"},
                predicate="t._missing_since IS NULL")
        m = merge.execute()
        inserted = m["num_target_rows_inserted"]
        updated = m["num_target_rows_updated"] - rep["written"].get("marked_missing", 0)
        rep["written"].update(inserted=inserted, updated=updated, unchanged=len(rows) - inserted - updated)
    rep["written"]["rows_in_table"] = read(path, [key]).num_rows


def watermark(path, field):
    """Newest updated_at already in the table. Read from the data, so it cannot disagree with it."""
    if not DeltaTable.is_deltatable(str(path)):
        return None
    col = read(path, [field])[field]
    # A future-dated row must not push the watermark past real changes.
    return pc.max(col.filter(pc.less_equal(col, pa.scalar(now(), TYPES["timestamp"])))).as_py()


def load(name, ep, cfg, api, data, full):
    rep = {"status": "ok", "mode": "full",
           "fetched": {"requests": 0, "pages": 0, "rows": 0, "duplicates": 0},
           "written": {"inserted": 0, "updated": 0, "unchanged": 0}, "went_wrong": [], "retried": Counter(), "unsure_about": {}}
    path = data / "tables" / name
    params, inc = dict(ep.get("params") or {}), ep.get("incremental")
    try:
        mark = watermark(path, inc["field"]) if inc and not full else None
        if mark:
            since = mark - dt.timedelta(hours=inc["lookback_hours"])
            params[inc["param"]] = since.strftime("%Y-%m-%dT%H:%M:%SZ")
            rep["mode"] = f"incremental since {params[inc['param']]}"
        rows = pull(api, name, ep, params, cfg, rep)
        if mark and not rows:  # the newest row we hold falls inside the window, so it should come back
            rep["went_wrong"].append("no rows returned, not even ones already loaded; was the source reset?")
        check(list(rows.values()), ep, cfg, rep)
        write(path, rows, ep, not mark, cfg, rep)
        if rep["went_wrong"]:
            rep["status"] = "warnings"
    except Exception as e:  # one endpoint failing must not stop the others or lose the report
        rep["status"] = "failed"
        rep["went_wrong"].append(f"{type(e).__name__}: {e}")
    return rep


def run(cfg, data, full=False):
    started = now()
    run_id = started.strftime("%Y%m%dT%H%M%S%fZ")
    api = Api(cfg, data / "raw", run_id)
    report = {"run_id": run_id, "status": "ok", "endpoints": {}}
    for name, ep in cfg["endpoints"].items():
        report["endpoints"][name] = load(name, ep, cfg, api, data, full)
    statuses = {e["status"] for e in report["endpoints"].values()}
    report["status"] = next((s for s in ("failed", "warnings") if s in statuses), "ok")
    report["seconds"] = round((now() - started).total_seconds(), 1)
    out = data / "reports" / f"{run_id}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default="config.yaml")
    ap.add_argument("--data", default="data", type=Path)
    ap.add_argument("--full", action="store_true")
    args = ap.parse_args()
    result = run(yaml.safe_load(Path(args.config).read_text(encoding="utf-8")), args.data, args.full)
    print(json.dumps(result, indent=2))
    sys.exit(result["status"] == "failed")
