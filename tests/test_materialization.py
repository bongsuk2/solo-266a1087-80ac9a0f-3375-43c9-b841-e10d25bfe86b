"""Tests for observation materialization: validation, versioning, read model."""

from __future__ import annotations

import asyncio
import gzip
import io
import math
import tarfile
import threading
import time
from pathlib import Path

import httpx
import pytest

from app.collector import Collector
from app.config import Settings
from app.main import create_app
from app.materializer import MaterializationError, build_observation_rows
from mock_source.app import app as source_app, state as source_state
from tests.conftest import free_port, run_server

STATION = "54511"
DATE = "2026-11-17"
HEADER = "station,date,time,temperature_c,pressure_hpa,wind_mps"


class Stack:
    def __init__(self, source_url: str, api_url: str):
        self.source_url = source_url
        self.api_url = api_url


async def _wait(client: httpx.AsyncClient, api: str, task_id: str, states: set[str], timeout: float = 60):
    deadline = time.monotonic() + timeout
    view = {}
    while time.monotonic() < deadline:
        view = (await client.get(f"{api}/tasks/{task_id}")).json()
        if view["state"] in states:
            return view
        await asyncio.sleep(0.05)
    raise AssertionError(f"timeout; last={view}")


async def _wait_job(client: httpx.AsyncClient, api: str, job_id: str,
                    states: set[str], timeout: float = 60) -> dict:
    deadline = time.monotonic() + timeout
    view = {}
    while time.monotonic() < deadline:
        view = (await client.get(f"{api}/materializations/{job_id}")).json()
        if view["state"] in states:
            return view
        await asyncio.sleep(0.03)
    raise AssertionError(f"job timeout; last={view}")


def _slots() -> list[str]:
    return [f"{h:02d}:{m:02d}" for h in range(24) for m in range(0, 60, 15)]


def make_package(tmp: Path, station: str, date: str, rows: list[str], name: str = "p.tar.gz",
                 extra_files: dict[str, bytes] | None = None) -> Path:
    csv_bytes = ("\n".join([HEADER, *rows]) + "\n").encode()
    path = tmp / name
    with gzip.open(path, mode="wb") as gz:
        with tarfile.open(fileobj=gz, mode="w") as archive:
            def add(member: str, data: bytes) -> None:
                info = tarfile.TarInfo(member)
                info.size = len(data)
                info.mtime = 0
                archive.addfile(info, io.BytesIO(data))

            add("observations.csv", csv_bytes)
            for member, data in (extra_files or {}).items():
                add(member, data)
    return path


def good_rows(station: str = STATION, date: str = DATE) -> list[str]:
    return [
        f"{station},{date},{slot},{-10.0 + i * 0.5:.2f},{1000.0 + i * 0.1:.2f},{(i % 20) * 0.75:.2f}"
        for i, slot in enumerate(_slots())
    ]


class ParserGate:
    """Blocks the materializer's worker thread without touching the event loop.

    The materializer runs parsing inside ``asyncio.to_thread``; synchronizing
    that thread through loop primitives breaks across shutdown/restart, so the
    gate uses plain threading events with a hard safety timeout.
    """

    def __init__(self, hold_seconds: float = 30.0):
        self.entered = threading.Event()
        self.release = threading.Event()
        self.hold_seconds = hold_seconds
        self.calls = 0

    def hold(self, real, path, station, date):
        self.calls += 1
        self.entered.set()
        if not self.release.wait(timeout=self.hold_seconds):
            raise TimeoutError("ParserGate was never released")
        return real(path, station, date)

    async def wait_entered(self, timeout: float = 15.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.entered.is_set():
                return
            await asyncio.sleep(0.02)
        raise AssertionError("worker never entered the gated parser")


@pytest.fixture
async def stack(tmp_path):
    source_state.revisions.clear()
    source_state.delay_seconds = 0.0
    source_state.chunk_delay_seconds = 0.0
    source_state.failing.clear()
    source_state.corrupting.clear()
    source_state.no_range.clear()
    source_state.requests.clear()

    source_port = free_port()
    api_port = free_port()
    settings = Settings(
        source_base_url=f"http://127.0.0.1:{source_port}",
        data_dir=tmp_path / "data",
        http_timeout=15,
        chunk_size=8 * 1024,
        max_source_resyncs=3,
    )
    collector = Collector(settings)
    api_app = create_app(settings, collector)
    async with run_server(source_app, source_port):
        async with run_server(api_app, api_port):
            async with httpx.AsyncClient(timeout=30) as client:
                yield Stack(f"http://127.0.0.1:{source_port}", f"http://127.0.0.1:{api_port}"), client, settings, collector


async def _completed_task(client: httpx.AsyncClient, api: str, station: str = STATION, date: str = DATE) -> str:
    task_id = (await client.post(f"{api}/tasks", json={"station": station, "date": date})).json()["id"]
    await client.post(f"{api}/tasks/{task_id}/start")
    view = await _wait(client, api, task_id, {"completed", "failed"})
    assert view["state"] == "completed", view
    return task_id


# ---------------------------------------------------------------------------
# Pure parser/validator tests
# ---------------------------------------------------------------------------
def test_parser_accepts_valid_day(tmp_path):
    package = make_package(tmp_path, STATION, DATE, good_rows())
    columns, rows = build_observation_rows(package, STATION, DATE)
    assert columns == ["station", "date", "time", "temperature_c", "pressure_hpa", "wind_mps"]
    assert len(rows) == 96
    assert [r["time"] for r in rows] == _slots()
    assert rows[0]["station"] == STATION and rows[0]["date"] == DATE
    assert all(isinstance(r["temperature_c"], float) for r in rows)


def test_parser_last_duplicate_row_wins(tmp_path):
    rows = good_rows()
    rows.append(f"{STATION},{DATE},00:00,99.99,1000.00,1.00")
    package = make_package(tmp_path, STATION, DATE, rows)
    _, parsed = build_observation_rows(package, STATION, DATE)
    assert len(parsed) == 96
    assert parsed[0]["temperature_c"] == 99.99


def test_parser_rejects_missing_slot(tmp_path):
    rows = good_rows()[:-1]  # drop 23:45
    package = make_package(tmp_path, STATION, DATE, rows)
    with pytest.raises(MaterializationError, match="96"):
        build_observation_rows(package, STATION, DATE)


def test_parser_rejects_station_mismatch(tmp_path):
    rows = good_rows(station="OTHER")
    package = make_package(tmp_path, STATION, DATE, rows)
    with pytest.raises(MaterializationError, match="station"):
        build_observation_rows(package, STATION, DATE)


def test_parser_rejects_date_mismatch(tmp_path):
    rows = good_rows(date="2020-01-01")
    package = make_package(tmp_path, STATION, DATE, rows)
    with pytest.raises(MaterializationError, match="date"):
        build_observation_rows(package, STATION, DATE)


@pytest.mark.parametrize("bad", ["nan", "inf", "-inf", "", "abc"])
def test_parser_rejects_non_finite_metrics(tmp_path, bad):
    rows = good_rows()
    rows[5] = f"{STATION},{DATE},{_slots()[5]},{bad},1000.00,1.00"
    package = make_package(tmp_path, STATION, DATE, rows)
    with pytest.raises(MaterializationError):
        build_observation_rows(package, STATION, DATE)


def test_parser_rejects_non_quarter_hour(tmp_path):
    rows = good_rows()
    rows[10] = f"{STATION},{DATE},02:07,1.0,1000.00,1.00"
    package = make_package(tmp_path, STATION, DATE, rows)
    with pytest.raises(MaterializationError, match="15-minute"):
        build_observation_rows(package, STATION, DATE)


def test_parser_rejects_missing_required_column(tmp_path):
    csv_bytes = ("station,date,time,temperature_c,pressure_hpa\n"
                 + "\n".join(good_rows()[:1]).replace(",1000.0,0.0", "") + "\n").encode()
    path = tmp_path / "bad.tar.gz"
    with gzip.open(path, mode="wb") as gz:
        with tarfile.open(fileobj=gz, mode="w") as archive:
            info = tarfile.TarInfo("observations.csv")
            info.size = len(csv_bytes)
            archive.addfile(info, io.BytesIO(csv_bytes))
    with pytest.raises(MaterializationError, match="wind_mps"):
        build_observation_rows(path, STATION, DATE)


def test_parser_accepts_seconds_and_extra_columns(tmp_path):
    rows = [r.replace(",", ":00,", 2) if False else r for r in good_rows()]
    # Add :00 seconds to each time and an extra column.
    extended = [HEADER + ",quality"]
    for i, r in enumerate(good_rows()):
        parts = r.split(",")
        parts[2] = parts[2] + ":00"
        extended.append(",".join(parts + ["ok"]))
    package = make_package(tmp_path, STATION, DATE, extended[1:])
    # Rebuild with extra column header.
    csv_bytes = ("\n".join(extended) + "\n").encode()
    path = tmp_path / "extra.tar.gz"
    with gzip.open(path, mode="wb") as gz:
        with tarfile.open(fileobj=gz, mode="w") as archive:
            info = tarfile.TarInfo("observations.csv")
            info.size = len(csv_bytes)
            archive.addfile(info, io.BytesIO(csv_bytes))
    columns, parsed = build_observation_rows(path, STATION, DATE)
    assert "quality" in columns
    assert len(parsed) == 96 and parsed[0]["quality"] == "ok"
    assert math.isfinite(parsed[0]["wind_mps"])


def test_parser_rejects_missing_csv(tmp_path):
    path = tmp_path / "nocsrv.tar.gz"
    with gzip.open(path, mode="wb") as gz:
        with tarfile.open(fileobj=gz, mode="w") as archive:
            info = tarfile.TarInfo("README.txt")
            data = b"hello"
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
    with pytest.raises(MaterializationError, match="observations.csv"):
        build_observation_rows(path, STATION, DATE)


def test_parser_rejects_broken_gzip(tmp_path):
    path = tmp_path / "broken.tar.gz"
    path.write_bytes(b"not a gzip at all")
    with pytest.raises(MaterializationError, match="archive"):
        build_observation_rows(path, STATION, DATE)


# ---------------------------------------------------------------------------
# End-to-end API tests against the real stack
# ---------------------------------------------------------------------------
async def test_materialize_and_query_day(stack):
    st, client, settings, collector = stack
    api = st.api_url
    task_id = await _completed_task(client, api)
    task = (await client.get(f"{api}/tasks/{task_id}")).json()

    resp = await client.post(f"{api}/tasks/{task_id}/materializations")
    assert resp.status_code == 202
    job = resp.json()
    assert job["state"] in {"queued", "running"}
    assert job["package_sha256"] == task["verified_sha256"]

    done = await _wait_job(client, api, job["id"], {"succeeded", "failed", "superseded"})
    assert done["state"] == "succeeded", done

    day = (await client.get(f"{api}/observations/{STATION}/{DATE}")).json()
    assert day["slot_count"] == 96
    assert day["package_sha256"] == task["verified_sha256"]
    assert [o["time"] for o in day["observations"]] == _slots()
    assert len(day["observations"][0]) >= 6
    for obs in day["observations"]:
        assert obs["station"] == STATION and obs["date"] == DATE
        assert math.isfinite(obs["temperature_c"])
        assert math.isfinite(obs["pressure_hpa"])
        assert math.isfinite(obs["wind_mps"])

    listing = (await client.get(f"{api}/observations")).json()
    assert any(d["station"] == STATION and d["date"] == DATE for d in listing)
    jobs = (await client.get(f"{api}/materializations", params={"station": STATION})).json()
    assert len(jobs) == 1 and jobs[0]["id"] == job["id"]


async def test_materialization_requires_completed_task(stack):
    st, client, settings, collector = stack
    api = st.api_url
    task_id = (await client.post(f"{api}/tasks", json={"station": STATION, "date": DATE})).json()["id"]
    resp = await client.post(f"{api}/tasks/{task_id}/materializations")
    assert resp.status_code == 409
    assert (await client.get(f"{api}/observations/{STATION}/{DATE}")).status_code == 404


async def test_duplicate_materialization_while_running_is_409(stack, monkeypatch):
    st, client, settings, collector = stack
    api = st.api_url
    task_id = await _completed_task(client, api)

    import app.materializer as mz
    real = mz.build_observation_rows
    gate = ParserGate()
    monkeypatch.setattr(
        mz, "build_observation_rows",
        lambda path, station, date: gate.hold(real, path, station, date),
    )

    first = await client.post(f"{api}/tasks/{task_id}/materializations")
    assert first.status_code == 202
    await gate.wait_entered()

    second = await client.post(f"{api}/tasks/{task_id}/materializations")
    assert second.status_code == 409
    gate.release.set()

    done = await _wait_job(client, api, first.json()["id"], {"succeeded", "failed"})
    assert done["state"] == "succeeded", done


async def test_failed_materialization_keeps_old_version(stack, tmp_path, monkeypatch):
    st, client, settings, collector = stack
    source, api = st.source_url, st.api_url
    task_id = await _completed_task(client, api)

    first = await client.post(f"{api}/tasks/{task_id}/materializations")
    good = await _wait_job(client, api, first.json()["id"], {"succeeded"})
    old_day = (await client.get(f"{api}/observations/{STATION}/{DATE}")).json()
    old_sha = old_day["package_sha256"]

    # Switch to a v2 whose CSV is invalid; force the materializer to see bad rows
    # by monkeypatching the parser for the next job only.
    import app.materializer as mz
    real = mz.build_observation_rows

    def reject_once(path, station, date):
        reject_once.calls += 1
        if reject_once.calls == 1:
            raise mz.MaterializationError("simulated invalid day")
        return real(path, station, date)
    reject_once.calls = 0
    monkeypatch.setattr(mz, "build_observation_rows", reject_once)

    await client.post(f"{source}/admin/revision",
                      json={"station": STATION, "date": DATE, "revision": "v2"})
    refreshed = (await client.post(f"{api}/tasks/{task_id}/refresh")).json()
    assert refreshed["state"] in {"running", "completed"}
    await _wait(client, api, task_id, {"completed", "failed"})

    # An auto materialization job should have been enqueued by the publish hook.
    deadline = time.monotonic() + 30
    failed_job = None
    while time.monotonic() < deadline:
        jobs = (await client.get(f"{api}/materializations",
                                 params={"station": STATION, "date": DATE})).json()
        if len(jobs) >= 2:
            failed_job = next((j for j in jobs if j["state"] == "failed"), None)
            if failed_job:
                break
        await asyncio.sleep(0.1)
    assert failed_job is not None, jobs
    assert "simulated invalid day" in (failed_job["error"] or "")

    # Old whole-day version with the old digest remains served.
    day = (await client.get(f"{api}/observations/{STATION}/{DATE}")).json()
    assert day["package_sha256"] == old_sha
    assert day["slot_count"] == 96

    # After the parser is healthy again, a new request publishes the new version.
    monkeypatch.setattr(mz, "build_observation_rows", real)
    again = await client.post(f"{api}/tasks/{task_id}/materializations")
    assert again.status_code == 202
    await _wait_job(client, api, again.json()["id"], {"succeeded"})
    new_day = (await client.get(f"{api}/observations/{STATION}/{DATE}")).json()
    task = (await client.get(f"{api}/tasks/{task_id}")).json()
    assert new_day["package_sha256"] == task["verified_sha256"]
    assert new_day["package_sha256"] != old_sha


async def test_refresh_does_not_block_and_pins_old_package(stack, monkeypatch):
    st, client, settings, collector = stack
    source, api = st.source_url, st.api_url
    task_id = await _completed_task(client, api)
    first = await client.post(f"{api}/tasks/{task_id}/materializations")
    await _wait_job(client, api, first.json()["id"], {"succeeded"})
    old_day = (await client.get(f"{api}/observations/{STATION}/{DATE}")).json()

    import app.materializer as mz
    real = mz.build_observation_rows
    gate = ParserGate()
    monkeypatch.setattr(
        mz, "build_observation_rows",
        lambda path, station, date: gate.hold(real, path, station, date),
    )

    await client.post(f"{source}/admin/revision",
                      json={"station": STATION, "date": DATE, "revision": "v2"})
    t0 = time.monotonic()
    refreshed = await client.post(f"{api}/tasks/{task_id}/refresh")
    # Refresh acceptance returns immediately; it never waits on materialization.
    assert time.monotonic() - t0 < 5
    assert refreshed.status_code == 200
    await gate.wait_entered()

    # While v2 processing is in flight, reads still return the pinned old version.
    mid = (await client.get(f"{api}/observations/{STATION}/{DATE}")).json()
    assert mid["package_sha256"] == old_day["package_sha256"]

    # A manual request while an auto job is queued/running is rejected (no mixing).
    conflict = await client.post(f"{api}/tasks/{task_id}/materializations")
    assert conflict.status_code == 409

    gate.release.set()
    await _wait(client, api, task_id, {"completed", "failed"})
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        day = (await client.get(f"{api}/observations/{STATION}/{DATE}")).json()
        if day["package_sha256"] != old_day["package_sha256"]:
            break
        await asyncio.sleep(0.1)
    task = (await client.get(f"{api}/tasks/{task_id}")).json()
    assert day["package_sha256"] == task["verified_sha256"]
    assert day["slot_count"] == 96


async def test_late_old_job_cannot_overwrite_new_version(stack, monkeypatch):
    st, client, settings, collector = stack
    source, api = st.source_url, st.api_url
    task_id = await _completed_task(client, api)

    import app.materializer as mz
    real = mz.build_observation_rows
    gate = ParserGate()

    def gated_build(path, station, date):
        if gate.calls == 0:
            # First job (v1) blocks until the test lets the v2 job get ahead.
            return gate.hold(real, path, station, date)
        return real(path, station, date)
    monkeypatch.setattr(mz, "build_observation_rows", gated_build)

    j1 = (await client.post(f"{api}/tasks/{task_id}/materializations")).json()
    await gate.wait_entered()

    # Publish v2 and accept its materialization; the v1 job remains blocked.
    await client.post(f"{source}/admin/revision",
                      json={"station": STATION, "date": DATE, "revision": "v2"})
    await client.post(f"{api}/tasks/{task_id}/refresh")
    await _wait(client, api, task_id, {"completed", "failed"})

    # Auto job for v2 will queue behind nothing (v1 is still running). Wait for
    # the v2 job to exist, then release v1.
    deadline = time.monotonic() + 30
    jobs = []
    while time.monotonic() < deadline:
        jobs = (await client.get(f"{api}/materializations",
                                 params={"station": STATION, "date": DATE})).json()
        if len(jobs) >= 2:
            break
        await asyncio.sleep(0.1)
    assert len(jobs) >= 2

    gate.release.set()  # let the late v1 job finish parsing
    # Both jobs settle; v1 must end superseded, v2 (or later) succeeds.
    await _wait_job(client, api, j1["id"], {"succeeded", "failed", "superseded"}, timeout=30)
    j1_view = (await client.get(f"{api}/materializations/{j1['id']}")).json()
    assert j1_view["state"] == "superseded", j1_view

    deadline = time.monotonic() + 30
    day = {}
    while time.monotonic() < deadline:
        day = (await client.get(f"{api}/observations/{STATION}/{DATE}")).json()
        task = (await client.get(f"{api}/tasks/{task_id}")).json()
        if day["package_sha256"] == task["verified_sha256"]:
            break
        await asyncio.sleep(0.1)
    task = (await client.get(f"{api}/tasks/{task_id}")).json()
    assert day["package_sha256"] == task["verified_sha256"]


async def test_restart_never_serves_half_day_and_resumes_job(stack):
    st, client, settings, collector = stack
    api = st.api_url
    task_id = await _completed_task(client, api)

    import app.materializer as mz
    real = mz.build_observation_rows
    gate = ParserGate()
    mz.build_observation_rows = lambda path, station, date: gate.hold(real, path, station, date)

    job = (await client.post(f"{api}/tasks/{task_id}/materializations")).json()
    await gate.wait_entered()

    # No version exists yet; restart while the worker is mid-processing.
    await collector.shutdown()
    assert (await client.get(f"{api}/observations/{STATION}/{DATE}")).status_code == 404

    # A new process reading the same database first sees the interrupted job...
    fresh = Collector(settings)
    reloaded = fresh.store.get_materialization_job(job["id"])
    assert reloaded["state"] == "interrupted"

    # ...then startup recovery requeues and restarts it.  Release the gate so the
    # resumed worker can complete.
    gate.release.set()
    await fresh.startup()

    deadline = time.monotonic() + 30
    view = {}
    while time.monotonic() < deadline:
        view = fresh.store.get_materialization_job(job["id"])
        if view["state"] == "succeeded":
            break
        await asyncio.sleep(0.05)
    assert view["state"] == "succeeded", dict(view)

    day = fresh.materializer.read_day(STATION, DATE)
    assert day is not None and day["slot_count"] == 96
    await fresh.shutdown()


async def test_restart_during_upgrade_keeps_old_version(stack):
    st, client, settings, collector = stack
    source, api = st.source_url, st.api_url
    task_id = await _completed_task(client, api)

    # v1 is fully materialized and readable.
    j1 = (await client.post(f"{api}/tasks/{task_id}/materializations")).json()
    await _wait_job(client, api, j1["id"], {"succeeded"})
    old_day = (await client.get(f"{api}/observations/{STATION}/{DATE}")).json()
    old_sha = old_day["package_sha256"]

    import app.materializer as mz
    real = mz.build_observation_rows
    gate = ParserGate()
    mz.build_observation_rows = lambda path, station, date: gate.hold(real, path, station, date)

    await client.post(f"{source}/admin/revision",
                      json={"station": STATION, "date": DATE, "revision": "v2"})
    await client.post(f"{api}/tasks/{task_id}/refresh")
    await _wait(client, api, task_id, {"completed", "failed"})
    await gate.wait_entered()

    # Restart while the v2 materialization is mid-flight.
    await collector.shutdown()
    # Old whole-day version survives the restart unchanged; no half day.
    fresh = Collector(settings)
    survived = fresh.materializer.read_day(STATION, DATE)
    assert survived is not None
    assert survived["package_sha256"] == old_sha
    assert survived["slot_count"] == 96

    gate.release.set()
    await fresh.startup()
    deadline = time.monotonic() + 30
    day = survived
    while time.monotonic() < deadline:
        day = fresh.materializer.read_day(STATION, DATE)
        if day and day["package_sha256"] != old_sha:
            break
        await asyncio.sleep(0.05)
    assert day and day["package_sha256"] != old_sha
    assert day["slot_count"] == 96
    task = fresh.store.get(task_id)
    assert day["package_sha256"] == task["verified_sha256"]
    await fresh.shutdown()


async def test_snapshot_pins_package_when_file_later_replaced(stack):
    st, client, settings, collector = stack
    source, api = st.source_url, st.api_url
    task_id = await _completed_task(client, api)
    task_before = (await client.get(f"{api}/tasks/{task_id}")).json()

    # Accept a materialization with the current package, then remove the package
    # file (simulating external loss) before the worker reads it.
    import app.materializer as mz
    real = mz.build_observation_rows
    gate = ParserGate()
    mz.build_observation_rows = lambda path, station, date: gate.hold(real, path, station, date)

    job = (await client.post(f"{api}/tasks/{task_id}/materializations")).json()
    await gate.wait_entered()
    # The pinned snapshot exists independently of the package directory.
    snapshots = list(settings.materializations_dir.glob("*.tar.gz"))
    assert snapshots and snapshots[0].stat().st_size == task_before["verified_size"]

    for pkg in settings.packages_dir.glob("*.tar.gz"):
        pkg.unlink()
    gate.release.set()
    done = await _wait_job(client, api, job["id"], {"succeeded", "failed"})
    assert done["state"] == "succeeded", done  # snapshot makes it self-contained
    day = (await client.get(f"{api}/observations/{STATION}/{DATE}")).json()
    assert day["package_sha256"] == task_before["verified_sha256"]


async def test_materialization_unknown_task_404(stack):
    st, client, settings, collector = stack
    resp = await client.post(f"{st.api_url}/tasks/does-not-exist/materializations")
    assert resp.status_code == 404
    assert (await client.get(f"{st.api_url}/materializations/does-not-exist")).status_code == 404
