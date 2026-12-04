#!/usr/bin/env python3
"""Mock practice-management API for the Data & AI Engineer practical exercise.

Standard library only. Deterministic: every start of the server produces the same data.

    python3 mock_api.py                 # serves http://localhost:8008/v1
    python3 mock_api.py --port 9000
    python3 mock_api.py --day 1         # start already advanced to simulated day 1
    python3 mock_api.py --host 0.0.0.0  # if your loader runs in a container

Endpoints (header X-API-Key: exercise-key-2026 required, except /v1/admin/day):
    GET  /v1/practitioners                       all rows, no paging
    GET  /v1/appointments?limit=&cursor=&updated_since=&include_deleted=
    POST /v1/admin/advance-day                   simulate the next business day
    GET  /v1/admin/day                           which simulated day the server is on
"""
import argparse
import base64
import datetime as dt
import json
import random
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

API_KEY = "exercise-key-2026"
SEED = 42
DAY0 = dt.datetime(2026, 10, 1, 0, 0, 0, tzinfo=dt.timezone.utc)
PAGE_LIMIT_MAX = 100

FIRST = ["Ava", "Noah", "Mia", "Leo", "Zoe", "Eli", "Isla", "Kai", "Ruby", "Max", "Ivy", "Finn"]
LAST = ["Nguyen", "Smith", "Patel", "Chen", "Walker", "Singh", "Brown", "Kaur", "Lee", "Taylor"]
DISCIPLINES = ["Physiotherapy", "Occupational Therapy", "Speech Pathology", "Psychology", "Dietetics"]
STATUSES = ["Booked", "Attended", "DNA", "Cancelled"]
SITES = ["Parramatta", "Liverpool", "Penrith", "Chatswood"]


def iso_z(t: dt.datetime) -> str:
    return t.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_z(s: str) -> dt.datetime:
    return dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)


def parse_since(value: str) -> dt.datetime:
    """ISO-8601 in any offset; a bare date or a naive timestamp is taken as UTC."""
    v = value.strip()
    if v[-1:] in ("Z", "z"):
        v = v[:-1] + "+00:00"
    try:
        t = dt.datetime.fromisoformat(v)
    except ValueError:
        raise ValueError("updated_since must be ISO-8601, e.g. 2026-10-01T00:00:00Z")
    if t.tzinfo is None:
        t = t.replace(tzinfo=dt.timezone.utc)
    return t


def render_start(t: dt.datetime, variant: int) -> str:
    if variant == 0:
        return iso_z(t)
    if variant == 1:
        return t.astimezone(dt.timezone(dt.timedelta(hours=10))).strftime("%Y-%m-%dT%H:%M:%S+10:00")
    return t.astimezone(dt.timezone(dt.timedelta(hours=10))).strftime("%d/%m/%Y %H:%M")


class State:
    def __init__(self):
        self.lock = threading.Lock()
        self.rnd = random.Random(SEED)
        self.day = 0
        self.requests = 0
        self.failed_once = set()
        self.practitioners = [
            {
                "id": f"P{i:03d}",
                "name": f"{FIRST[i % len(FIRST)]} {LAST[(i * 7) % len(LAST)]}",
                "discipline": DISCIPLINES[i % len(DISCIPLINES)],
                "site": SITES[i % len(SITES)],
                "active": True,
            }
            for i in range(1, 26)
        ]
        self.appointments = [self._make_appointment(i, day=0) for i in range(1, 1001)]

    # --- data generation -------------------------------------------------
    def _make_appointment(self, i: int, day: int) -> dict:
        r = self.rnd
        start = DAY0 - dt.timedelta(days=r.randint(1, 120), hours=r.randint(-9, 9), minutes=r.choice([0, 15, 30, 45]))
        updated = DAY0 + dt.timedelta(days=day) - dt.timedelta(hours=r.randint(1, 23), minutes=r.randint(0, 59))
        if day == 0:
            updated = updated - dt.timedelta(days=r.randint(0, 60))
        fee = r.choice([85, 95, 120, 150, 193.99])
        rec = {
            "id": f"A{i:06d}",
            "practitioner_id": f"P{r.randint(1, 25):03d}",
            "client_ref": f"C{r.randint(1, 400):04d}",
            "start": render_start(start, i % 3),
            "duration_min": r.choice([30, 45, 60]),
            "status": r.choice(STATUSES),
            "fee": f"{fee:.2f}" if i % 5 == 0 else fee,
            "updated_at": iso_z(updated),
            "deleted": False,
        }
        if i % 97 == 0:
            rec["start"] = None
            rec["status"] = "Cancelled"
        if i > 700:
            rec["contact"] = {"phone": f"04{r.randint(10000000, 99999999)}", "preferred": r.choice(["sms", "phone"])}
        else:
            rec["phone"] = f"04{r.randint(10000000, 99999999)}"
        if i > 850:
            rec["tags"] = r.sample(["ndis", "private", "follow-up", "initial", "telehealth"], k=r.randint(0, 2))
        return rec

    def advance_day(self) -> dict:
        with self.lock:
            self.day += 1
            r = self.rnd
            live = [a for a in self.appointments if not a["deleted"]]
            changed = r.sample(live, 40)
            now = DAY0 + dt.timedelta(days=self.day)
            for a in changed:
                a["status"] = r.choice(STATUSES)
                a["updated_at"] = iso_z(now - dt.timedelta(hours=r.randint(1, 20)))
            for i in range(len(self.appointments) + 1, len(self.appointments) + 26):
                self.appointments.append(self._make_appointment(i, day=self.day))
            deleted = r.sample([a for a in live if a not in changed], 3)
            for a in deleted:
                a["deleted"] = True
                a["updated_at"] = iso_z(now - dt.timedelta(hours=r.randint(1, 20)))
            self.practitioners[4]["active"] = False
            self.practitioners[11]["name"] = self.practitioners[11]["name"] + "-Jones"
            return {"day": self.day}

    # --- paging ------------------------------------------------------------
    def page(self, rows: list, cursor: "str | None", limit: int, overlap_from: int = 300) -> "tuple[list, str]":
        offset = 0
        if cursor:
            try:
                offset = int(base64.urlsafe_b64decode(cursor.encode()).decode())
            except Exception:
                raise ValueError("bad cursor")

        eff = offset - 1 if offset >= overlap_from else offset
        chunk = rows[eff: eff + limit]
        next_offset = offset + limit

        next_cursor = base64.urlsafe_b64encode(str(next_offset if chunk else offset).encode()).decode()
        return chunk, next_cursor


STATE: State


class Handler(BaseHTTPRequestHandler):
    server_version = "PracticeMockAPI/1.1"

    def log_message(self, fmt, *args):  # quieter
        pass

    def _send(self, code: int, body: dict, extra: "dict | None" = None):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def _auth_ok(self) -> bool:
        if self.headers.get("X-API-Key") != API_KEY:
            self._send(401, {"error": "invalid or missing X-API-Key"})
            return False
        return True

    def _rate_limited(self) -> bool:
        with STATE.lock:
            STATE.requests += 1
            n = STATE.requests
        if n % 7 == 0:
            self._send(429, {"error": "rate limited"}, {"Retry-After": "1"})
            return True
        return False

    @staticmethod
    def _limit(q: dict) -> int:
        limit = int(q.get("limit", 100))
        if limit < 1:
            raise ValueError("limit must be a positive integer")
        return min(limit, PAGE_LIMIT_MAX)

    def do_GET(self):
        u = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        if u.path == "/v1/admin/day":
            return self._send(200, {"day": STATE.day})
        if not self._auth_ok() or self._rate_limited():
            return
        if u.path == "/v1/practitioners":
            return self._send(200, {"data": STATE.practitioners})
        if u.path == "/v1/appointments":
            return self._appointments(q)
        return self._send(404, {"error": "not found"})

    def _appointments(self, q: dict):
        try:
            limit = self._limit(q)
        except ValueError:
            return self._send(400, {"error": "limit must be a positive integer"})
        include_deleted = q.get("include_deleted", "false").lower() == "true"
        since = None
        if q.get("updated_since"):
            try:
                since = parse_since(q["updated_since"])
            except ValueError as e:
                return self._send(400, {"error": str(e)})
        with STATE.lock:
            rows = sorted(STATE.appointments, key=lambda a: (a["updated_at"], a["id"]))
            if since is not None:
                rows = [a for a in rows if parse_z(a["updated_at"]) >= since]
            if not include_deleted:
                rows = [a for a in rows if not a["deleted"]]
            cursor = q.get("cursor")
            key = ("appointments", cursor or "")
            if cursor and key not in STATE.failed_once and self._offset(cursor) == 500:
                STATE.failed_once.add(key)
                return self._send(500, {"error": "upstream timeout, please retry"})
            try:
                chunk, nxt = STATE.page(rows, cursor, limit)
            except ValueError as e:
                return self._send(400, {"error": str(e)})
        return self._send(200, {"data": chunk, "next_cursor": nxt, "page_size": limit})

    @staticmethod
    def _offset(cursor: str) -> int:
        try:
            return int(base64.urlsafe_b64decode(cursor.encode()).decode())
        except Exception:
            return -1

    def do_POST(self):
        u = urlparse(self.path)
        if not self._auth_ok():
            return
        if u.path == "/v1/admin/advance-day":
            return self._send(200, STATE.advance_day())
        return self._send(404, {"error": "not found"})


def serve(state: State, handler=Handler, host: str = "127.0.0.1", port: int = 8008, banner: str = "mock practice API"):
    global STATE
    STATE = state
    srv = ThreadingHTTPServer((host, port), handler)
    print(f"{banner} on http://{host}:{port}/v1  (day {state.day}; X-API-Key: {API_KEY})", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


def main():
    ap = argparse.ArgumentParser(description="mock practice-management API")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8008)
    ap.add_argument("--day", type=int, default=0, help="start already advanced to this simulated day")
    args = ap.parse_args()
    state = State()
    for _ in range(args.day):
        state.advance_day()
    serve(state, Handler, args.host, args.port)


if __name__ == "__main__":
    main()
