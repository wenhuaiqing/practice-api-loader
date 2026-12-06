"""Runs the real loader against the real mock server and compares tables with the server's own state."""
import copy
import datetime as dt
import threading
from decimal import Decimal
from http.server import ThreadingHTTPServer
from pathlib import Path

import pytest
import yaml
from deltalake import DeltaTable

import loader
import mock_api

AEST = dt.timezone(dt.timedelta(hours=10))


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("PRACTICE_API_KEY", mock_api.API_KEY)
    monkeypatch.setattr(loader.time, "sleep", lambda s: None)
    mock_api.STATE = mock_api.State()
    srv = ThreadingHTTPServer(("127.0.0.1", 0), mock_api.Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    cfg = yaml.safe_load(Path(__file__).with_name("config.yaml").read_text())
    cfg["base_url"] = f"http://127.0.0.1:{srv.server_port}/v1"
    yield cfg, tmp_path
    srv.shutdown()


def table(data, name="appointments"):
    rows = DeltaTable(str(data / "tables" / name)).to_pyarrow_table(engine="datafusion").to_pylist()
    assert len(rows) == len({r["id"] for r in rows}), "duplicate ids"
    return {r["id"]: r for r in rows}


def start_of(value):
    if value is None:
        return None
    if value.endswith("Z"):
        return mock_api.parse_z(value)
    if "+" in value:
        return dt.datetime.fromisoformat(value)
    return dt.datetime.strptime(value, "%d/%m/%Y %H:%M").replace(tzinfo=AEST)


def assert_matches_source(data):
    got = table(data)
    assert set(got) == {a["id"] for a in mock_api.STATE.appointments}
    for a in mock_api.STATE.appointments:
        g, start = got[a["id"]], start_of(a["start"])
        assert (g["status"], g["deleted"], g["practitioner_id"]) == (a["status"], a["deleted"], a["practitioner_id"])
        assert g["fee"] == Decimal(str(a["fee"]))
        assert g["updated_at"] == mock_api.parse_z(a["updated_at"])
        assert g["start_at"] == start
        assert g["start_date"] == (start and start.astimezone(AEST).date())
        assert g["phone"] == a.get("phone", a.get("contact", {}).get("phone"))
        assert g["tags"] == a.get("tags")
    people = table(data, "practitioners")
    assert {k: (p["name"], p["active"]) for k, p in people.items()} == {
        p["id"]: (p["name"], p["active"]) for p in mock_api.STATE.practitioners}


def test_three_days_and_a_rerun(env):
    cfg, data = env
    assert loader.run(cfg, data)["status"] == "ok"
    assert_matches_source(data)
    again = loader.run(cfg, data)["endpoints"]["appointments"]
    assert (again["written"]["inserted"], again["written"]["updated"]) == (0, 0)
    for _ in range(2):
        mock_api.STATE.advance_day()
        rep = loader.run(cfg, data)["endpoints"]["appointments"]
        assert rep["fetched"]["rows"] < 200
        assert_matches_source(data)
    assert sum(r["deleted"] for r in table(data).values()) == 6


def test_source_changes_while_paging(env, monkeypatch):
    cfg, data = env
    real, calls = loader.Api.get, []

    def get(self, name, *a):
        calls.append(name)
        if calls.count("appointments") == 6 and name == "appointments":
            mock_api.STATE.advance_day()
        return real(self, name, *a)
    monkeypatch.setattr(loader.Api, "get", get)
    loader.run(cfg, data)
    monkeypatch.setattr(loader.Api, "get", real)
    loader.run(cfg, data)   # practitioners were read before the day changed
    assert_matches_source(data)


def test_failed_read_writes_nothing_then_recovers(env, monkeypatch):
    cfg, data = env
    monkeypatch.setattr(loader, "MAX_ATTEMPTS", 1)
    rep = loader.run(cfg, data)
    assert rep["status"] == "failed"
    assert not (data / "tables" / "appointments").exists()
    monkeypatch.setattr(loader, "MAX_ATTEMPTS", 6)
    loader.run(cfg, data)
    assert_matches_source(data)


def test_rows_that_vanish_are_flagged_and_can_return(env):
    cfg, data = env
    loader.run(cfg, data)
    person, appt = mock_api.STATE.practitioners.pop(3), mock_api.STATE.appointments.pop(10)
    rep = loader.run(cfg, data, full=True)["endpoints"]
    assert [rep[n]["written"]["marked_missing"] for n in rep] == [1, 1]
    assert [rep[n]["written"]["updated"] for n in rep] == [0, 0]
    assert table(data, "practitioners")[person["id"]]["_missing_since"]
    assert table(data)[appt["id"]]["_missing_since"]
    mock_api.STATE.practitioners.append(person)
    loader.run(cfg, data)
    assert table(data, "practitioners")[person["id"]]["_missing_since"] is None
    mock_api.STATE.practitioners[:] = mock_api.STATE.practitioners[:5]
    assert loader.run(cfg, data)["endpoints"]["practitioners"]["status"] == "failed"
    assert not any(p["_missing_since"] for p in table(data, "practitioners").values())


def test_renamed_field_stops_the_load(env):
    cfg, data = env
    loader.run(cfg, data)
    before = table(data)
    for a in mock_api.STATE.appointments:
        a["amount"] = a.pop("fee")
    rep = loader.run(cfg, data, full=True)
    assert rep["endpoints"]["appointments"]["status"] == "failed"
    assert table(data) == before


def test_new_field_is_kept_then_mapped(env):
    cfg, data = env
    loader.run(cfg, data)
    for a in mock_api.STATE.appointments:
        a["room"] = "R1"
    rep = loader.run(cfg, data, full=True)
    assert rep["status"] == "warnings"
    assert table(data)["A000001"]["_extra"] == '{"room": "R1"}'
    cfg = copy.deepcopy(cfg)
    cfg["endpoints"]["appointments"]["columns"]["room"] = {"type": "string"}
    assert loader.run(cfg, data, full=True)["status"] == "ok"
    assert table(data)["A000001"]["room"] == "R1"


def test_rescheduled_to_another_month_and_null_start(env):
    cfg, data = env
    loader.run(cfg, data)
    mock_api.STATE.appointments[0].update(start="2026-11-20T09:00:00+11:00", updated_at="2026-10-05T00:00:00Z")
    loader.run(cfg, data)
    assert table(data)["A000001"]["start_month"] == "2026-11"
    # A quiet day where the only recent change has no start must still load.
    mock_api.STATE.appointments[1].update(start=None, updated_at="2026-10-09T00:00:00Z")
    loader.run(cfg, data)
    mock_api.STATE.appointments[1].update(status="DNA")
    rep = loader.run(cfg, data)["endpoints"]["appointments"]
    assert (rep["status"], rep["fetched"]["rows"], rep["written"]["updated"]) == ("ok", 1, 1)


def test_source_reset_is_reported_and_changes_nothing(env):
    cfg, data = env
    loader.run(cfg, data)
    mock_api.STATE.advance_day()
    loader.run(cfg, data)
    before = table(data)
    mock_api.STATE = mock_api.State()
    assert loader.run(cfg, data)["endpoints"]["appointments"]["status"] == "warnings"
    assert table(data) == before


def test_new_date_format_stops_the_load_until_configured(env):
    cfg, data = env
    loader.run(cfg, data)
    before = table(data)
    for a in mock_api.STATE.appointments[:30]:
        a.update(start="Jul 11 2026 4:00PM", updated_at="2026-10-02T05:00:00Z")
    assert loader.run(cfg, data)["endpoints"]["appointments"]["status"] == "failed"
    assert table(data) == before
    cfg["datetime_formats"].append("%b %d %Y %I:%M%p")
    assert loader.run(cfg, data)["status"] == "ok"
    assert table(data)["A000001"]["start_at"] == dt.datetime(2026, 7, 11, 6, tzinfo=dt.timezone.utc)


def test_full_run_trusts_the_source_even_if_updated_at_went_backwards(env):
    cfg, data = env
    loader.run(cfg, data)
    mock_api.STATE.appointments[0].update(status="Fixed", updated_at="2026-07-01T00:00:00Z")
    loader.run(cfg, data, full=True)
    assert table(data)["A000001"]["status"] == "Fixed"


def test_same_fee_in_a_different_form_is_not_a_change(env):
    cfg, data = env
    loader.run(cfg, data)
    for a in mock_api.STATE.appointments:
        a["fee"] = f"{Decimal(str(a['fee'])):.2f}" if not isinstance(a["fee"], str) else float(a["fee"])
    rep = loader.run(cfg, data, full=True)["endpoints"]["appointments"]
    assert (rep["status"], rep["written"]["updated"]) == ("ok", 0)
