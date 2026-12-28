import json
import os
from collections import Counter, defaultdict
from pathlib import Path
from struct import Struct
from types import SimpleNamespace

import pytest
import trio

from flockwave.server.ext.mavlink.ftp import MAVFTPErrorCode, MAVFTPOpCode
from flockwave.server.ext.mavlink.log_collection import collect as collect_module
from flockwave.server.ext.mavlink.log_collection.cli import ServerSession
from flockwave.server.ext.mavlink.log_collection.collect import (
    CollectRequest,
    Refused,
    collect,
    exclusive,
    newest_first,
    recovery_state,
)
from flockwave.server.ext.mavlink.log_collection.download import (
    Coverage,
    mavftp_crc32,
)
from flockwave.server.ext.mavlink.log_collection.ftp_client import ListingEntry
from flockwave.server.ext.mavlink.log_collection.log_data import list_entry
from flockwave.server.ext.mavlink.log_collection.runner import collect_with_status
from flockwave.server.ext.mavlink.log_collection.status import Status
from flockwave.server.show.utils import crc32_mavftp

HEADER = Struct("<HBBBBBxI")
OP = MAVFTPOpCode


class Message(SimpleNamespace):
    def get_type(self):
        return self.mavpackettype

    def get_srcSystem(self):
        return 3

    def get_srcComponent(self):
        return 1


class FakeFlightController:
    """ArduPilot-like MAVFTP, log transfer, parameters and heartbeat.

    Like ArduPilot 4.7, one worker serves MAVFTP requests in order, a burst
    sends up to 2000 replies paced by ``packet_interval`` and later requests
    wait until it ends. LOG_DATA goes out every ``log_data_interval`` while a
    range is pending; a new range is ignored until the current one is sent.
    """

    system_id = 3
    description = {"kind": "fake"}

    def __init__(self, files: dict[str, bytes], lastlog: int | None = None):
        self.burst_length = 2000
        self.packet_interval = 0.003
        self.link_down_until = 0.0
        self.downlink_down_until = 0.0
        self.ftp_requests: Counter[int] = Counter()
        self._ftp_queue, self._ftp_requests = trio.open_memory_channel(5)
        self.log_data_interval = 0.001
        self.log_transfer_enabled = True
        self.dropped_log_data: set[int] = set()
        self.log_requests: Counter[str] = Counter()
        self._log_range: tuple[int, int, int] | None = None
        self.files = dict(files)
        if lastlog is not None:
            self.lastlog = lastlog
        self.params = {
            "SHOW_START_AUTH": 0.0,
            "SHOW_START_TIME": -1.0,
            "LOG_DISARMED": 1.0,
            "LOG_MAX_FILES": 500.0,
        }
        self.base_mode = 89
        self.millivolts = 12600
        self.dropped_burst_packets: set[int] = set()
        self.crc_override: int | None = None
        self.answer_reads_until: int | None = None
        self.param_writes: list[tuple[str, float]] = []
        self.on_read = None
        self.stale_session = False
        self._last_reply = 0.0
        self._subscribers = defaultdict(list)

    def subscribe(self, message_type):
        sender, receiver = trio.open_memory_channel(4096)
        subscribers = self._subscribers[message_type]

        class Subscription:
            def __enter__(self):
                subscribers.append(sender)
                return receiver

            def __exit__(self, *_):
                subscribers.remove(sender)

        return Subscription()

    async def run_telemetry(self):
        while True:
            self.report_telemetry()
            await trio.sleep(0.2)

    def report_telemetry(self):
        self._publish("HEARTBEAT", base_mode=self.base_mode)
        self._publish("SYS_STATUS", voltage_battery=self.millivolts)

    @property
    def lastlog(self) -> int:
        return int(self.files["LASTLOG.TXT"])

    @lastlog.setter
    def lastlog(self, number: int) -> None:
        self.files["LASTLOG.TXT"] = f"{number}\r\n".encode()

    def _log_name(self, log_id: int) -> str:
        """AP_Logger_Backend::log_num_from_list_entry: entry 1 is the oldest."""
        numbers = [int(name[:8]) for name in self.files if name.endswith(".BIN")]
        above = [n for n in numbers if n > self.lastlog]
        oldest = min(above) if above else min(numbers)
        return f"{(oldest + log_id - 2) % 500 + 1:08}.BIN"

    def _num_logs(self) -> int:
        oldest = int(self._log_name(1)[:8])
        return (self.lastlog - oldest) % 500 + 1

    def _on_log_request_list(self, start, end, **_):
        self.log_requests["list"] += 1
        if self.link_is_down() or not self.log_transfer_enabled or self._log_range:
            return
        num_logs = self._num_logs()
        for log_id in range(max(start, 1), min(end, num_logs) + 1):
            self._publish(
                "LOG_ENTRY",
                id=log_id,
                num_logs=num_logs,
                time_utc=1_764_000_000 + log_id,
                size=len(self.files.get(self._log_name(log_id), b"")),
            )

    def _on_log_request_data(self, id, ofs, count, **_):
        self.log_requests["data"] += 1
        if self.link_is_down() or not self.log_transfer_enabled:
            return
        if self._log_range:
            self.log_requests["ignored while sending"] += 1
            return
        self._log_range = (id, ofs, count)

    def _on_log_request_end(self, **_):
        self.log_requests["end"] += 1
        if not self.link_is_down():
            self._log_range = None

    async def run_log_data(self):
        while True:
            await trio.sleep(self.log_data_interval)
            if self._log_range is None:
                continue
            log_id, offset, remaining = self._log_range
            content = self.files[self._log_name(log_id)]
            chunk = content[offset : offset + min(90, remaining)]
            stalled = (
                self.answer_reads_until is not None
                and offset >= self.answer_reads_until
            )
            if offset in self.dropped_log_data:
                self.dropped_log_data.discard(offset)
            elif not stalled and not self.downlink_is_down():
                self._publish(
                    "LOG_DATA",
                    id=log_id,
                    ofs=offset,
                    count=len(chunk),
                    data=chunk.ljust(90, b"\0"),
                )
            remaining -= len(chunk)
            self._log_range = (
                (log_id, offset + len(chunk), remaining)
                if len(chunk) == 90 and remaining
                else None
            )
            if self.on_read:
                self.on_read(offset)

    async def run_ftp(self):
        async for payload in self._ftp_requests:
            await self._serve_ftp(payload)

    def link_is_down(self) -> bool:
        return trio.current_time() < self.link_down_until

    def downlink_is_down(self) -> bool:
        return trio.current_time() < max(self.link_down_until, self.downlink_down_until)

    async def send(self, message_type, **fields):
        await trio.lowlevel.checkpoint()
        getattr(self, f"_on_{message_type.lower()}")(**fields)

    def _on_file_transfer_protocol(self, payload, **_):
        if not self.link_is_down():
            try:
                self._ftp_queue.send_nowait(payload)
            except trio.WouldBlock:
                pass

    def _publish(self, message_type, **fields):
        for subscriber in self._subscribers.get(message_type, ()):
            subscriber.send_nowait(Message(mavpackettype=message_type, **fields))

    def _on_param_request_read(self, param_id, **_):
        name = param_id.decode()
        if name in self.params:
            self._publish(
                "PARAM_VALUE",
                param_id=name,
                param_value=self.params[name],
                param_type=2,
            )

    def _on_param_set(self, param_id, param_value, **_):
        name = param_id.decode()
        self.params[name] = param_value
        self.param_writes.append((name, param_value))
        self._on_param_request_read(param_id)

    def _reply(self, seq, req, opcode=OP.ACK, data=b"", offset=0, burst=False):
        self._last_reply = trio.current_time()
        if self.downlink_is_down():
            return
        payload = HEADER.pack(
            seq & 0xFFFF, self.session, opcode, len(data), req, burst, offset
        )
        self._publish(
            "FILE_TRANSFER_PROTOCOL", payload=(payload + data).ljust(251, b"\0")
        )

    def _nak(self, seq, req, code):
        self._reply(seq, req, OP.NAK, bytes([code]))

    async def _serve_ftp(self, payload):
        seq, self.session, opcode, size, _, _, offset = HEADER.unpack_from(payload)
        self.ftp_requests[opcode] += 1
        data = bytes(payload[12 : 12 + size])
        name = data.decode().rsplit("/", 1)[-1]
        if self.stale_session:
            if trio.current_time() - self._last_reply < 3:
                return self._nak(seq + 1, opcode, MAVFTPErrorCode.INVALID_SESSION)
            self.stale_session = False
        if opcode == OP.LIST_DIRECTORY:
            names = sorted(self.files)
            if offset >= len(names):
                return self._nak(seq + 1, opcode, MAVFTPErrorCode.EOF)
            entry = f"F{names[offset]}\t{len(self.files[names[offset]])}\0"
            return self._reply(seq + 1, opcode, data=entry.encode())
        if opcode == OP.OPEN_FILE_RO:
            if name not in self.files:
                return self._nak(seq + 1, opcode, MAVFTPErrorCode.FAIL_ERRNO)
            self.open = name
            return self._reply(
                seq + 1, opcode, data=len(self.files[name]).to_bytes(4, "little")
            )
        if opcode == OP.CALC_FILE_CRC32:
            crc = (
                self.crc_override
                if self.crc_override is not None
                else crc32_mavftp(self.files[name])
            )
            return self._reply(seq + 1, opcode, data=crc.to_bytes(4, "little"))
        if opcode == OP.TERMINATE_SESSION:
            return self._reply(seq + 1, opcode)
        content = self.files[self.open]
        if opcode == OP.READ_FILE:
            return self._read(seq + 1, opcode, content, offset, size)
        if opcode == OP.BURST_READ_FILE:
            for index in range(self.burst_length):
                if not self._read(
                    seq + 1 + index,
                    opcode,
                    self.files[self.open],
                    offset + index * 239,
                    239,
                    burst=index == self.burst_length - 1,
                    index=index,
                ):
                    return
                await trio.sleep(self.packet_interval)

    def _read(self, seq, opcode, content, offset, size, burst=False, index=None):
        if self.answer_reads_until is not None and offset >= self.answer_reads_until:
            return False
        chunk = content[offset : offset + size]
        if not chunk:
            self._nak(seq, opcode, MAVFTPErrorCode.EOF)
            return False
        if index not in self.dropped_burst_packets:
            self._reply(seq, opcode, data=chunk, offset=offset, burst=burst)
        if self.on_read:
            self.on_read(offset)
        return True


def log_bytes(number: int, size: int) -> bytes:
    return bytes((number * 31 + i * 7) & 0xFF for i in range(size))


@pytest.fixture(autouse=True)
def lock_directory(tmp_path, monkeypatch):
    monkeypatch.setattr(collect_module, "LOCK_DIRECTORY", tmp_path / "locks")


@pytest.fixture(autouse=True)
def inline_threads(monkeypatch):
    """A worker thread lets the autojump clock race ahead; inline, file work
    takes no virtual time and the fake link's timing is exact."""

    async def run_sync(function, *args, **_):
        await trio.lowlevel.checkpoint()
        return function(*args)

    monkeypatch.setattr(trio.to_thread, "run_sync", run_sync)


@pytest.fixture
def fc(nursery):
    controller = FakeFlightController(
        {f"{n:08}.BIN": log_bytes(n, 30_000 + n * 1_000) for n in (1, 2, 3)},
        lastlog=3,
    )
    nursery.start_soon(controller.run_telemetry)
    nursery.start_soon(controller.run_ftp)
    nursery.start_soon(controller.run_log_data)
    return controller


def request(tmp_path: Path, **kwds) -> CollectRequest:
    return CollectRequest(directory=tmp_path / "03", log_dir="logs", **kwds)


async def run(fc, tmp_path, **kwds):
    with exclusive(tmp_path / "03", fc.system_id):
        return await collect(fc, request(tmp_path, **kwds), Status("03"))


def test_one_collection_per_system_whatever_the_environment(tmp_path, monkeypatch):
    """The server and the direct-link CLI may run with different runtime and
    temporary directories; they must still exclude each other."""
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path / "server-runtime"))
    monkeypatch.setenv("TMPDIR", str(tmp_path / "server-tmp"))
    with exclusive(tmp_path / "server", 3):
        monkeypatch.delenv("XDG_RUNTIME_DIR")
        monkeypatch.setenv("TMPDIR", str(tmp_path / "cli-tmp"))
        with pytest.raises(Refused, match="system 3"):
            with exclusive(tmp_path / "usb", 3):
                pass


def test_crc_matches_ardupilot_definition():
    data = os.urandom(10_000)
    assert mavftp_crc32(data) == crc32_mavftp(data)
    assert mavftp_crc32(data[5000:], mavftp_crc32(data[:5000])) == crc32_mavftp(data)


def test_coverage_merges_and_reports_gaps():
    coverage = Coverage([[10, 20], [30, 40]])
    coverage.add(18, 31)
    coverage.add(50, 60)
    assert coverage.spans == [[10, 40], [50, 60]]
    assert coverage.gaps(70) == [(0, 10), (40, 50), (60, 70)]
    assert coverage.covered == 40


def test_newest_first_follows_lastlog_across_wraparound():
    entries = [ListingEntry(f"{n:08}.BIN", 1, True) for n in (1, 2, 499, 500)]
    assert [e.name[:8] for e in newest_first(entries, 2)] == [
        "00000002",
        "00000001",
        "00000500",
        "00000499",
    ]
    assert newest_first(entries, None)[0].name == "00000500.BIN"


async def test_collects_newest_logs_and_restores_logging(fc, tmp_path, autojump_clock):
    receipt = await run(fc, tmp_path, latest=2)

    assert receipt["complete"], receipt
    assert [f["file"] for f in receipt["files"]] == ["00000003.BIN", "00000002.BIN"]
    directory = tmp_path / "03"
    for name in ("00000003.BIN", "00000002.BIN"):
        assert (directory / name).read_bytes() == fc.files[name]
        assert json.loads((directory / f"{name}.json").read_text())["bytes"] == len(
            fc.files[name]
        )
    manifest = json.loads((directory / "manifest.json").read_text())
    assert [f["file"] for f in manifest["files"]] == ["00000002.BIN", "00000003.BIN"]
    assert fc.param_writes == [("LOG_DISARMED", 0), ("LOG_DISARMED", 1.0)]
    assert not recovery_state(fc.system_id).exists()
    assert not list(directory.glob("*.part*"))
    assert receipt["provenance"]["tool"] == "axio-fc-logs"


async def test_lost_burst_packets_are_fetched_again(fc, tmp_path, autojump_clock):
    fc.files["00000009.BIN"] = log_bytes(9, BIG)
    fc.dropped_burst_packets = {3, 4, 50, *range(100, 130)}
    receipt = await run(fc, tmp_path, files=("00000009.BIN",), method="mavftp")
    assert receipt["complete"], receipt
    assert (tmp_path / "03" / "00000009.BIN").read_bytes() == fc.files["00000009.BIN"]
    # Gaps before received bytes are read, not burst again from their start.
    assert fc.ftp_requests[OP.BURST_READ_FILE] == 2


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"base_mode": 89 | 128}, "armed"),
        ({"params": {"SHOW_START_AUTH": 1.0}}, "authorized"),
        ({"params": {"SHOW_START_TIME": 1234.0}}, "scheduled"),
    ],
)
async def test_refuses_before_touching_the_flight_controller(
    fc, tmp_path, autojump_clock, change, reason
):
    fc.base_mode = change.get("base_mode", fc.base_mode)
    fc.params.update(change.get("params", {}))
    receipt = await run(fc, tmp_path)
    assert not receipt["complete"]
    assert reason in receipt["error"]
    assert fc.param_writes == []
    assert not list((tmp_path / "03").glob("*.BIN*"))


async def test_crc_mismatch_rejects_and_discards_the_copy(fc, tmp_path, autojump_clock):
    fc.crc_override = 0x12345678
    receipt = await run(fc, tmp_path)
    assert not receipt["complete"]
    assert receipt["files"][0]["status"] == "failed"
    assert "CRC32" in receipt["files"][0]["error"]
    directory = tmp_path / "03"
    assert not list(directory.glob("*.BIN*"))
    assert fc.params["LOG_DISARMED"] == 1.0
    assert receipt["log_disarmed"]["restore_verified"]


async def test_stalled_transfer_resumes_on_the_next_run(fc, tmp_path, autojump_clock):
    fc.answer_reads_until = 20_000
    first = await run(fc, tmp_path)
    assert not first["complete"]
    assert "stalled" in first["error"]
    assert fc.params["LOG_DISARMED"] == 1.0
    assert not (tmp_path / "03" / "00000003.BIN").exists()

    fc.answer_reads_until = None
    second = await run(fc, tmp_path)
    assert second["complete"], second
    assert second["files"][0]["resumed_from_bytes"] >= 19_000
    assert (tmp_path / "03" / "00000003.BIN").read_bytes() == fc.files["00000003.BIN"]


async def test_corrupted_partial_is_rejected_on_resume(fc, tmp_path, autojump_clock):
    fc.answer_reads_until = 20_000
    await run(fc, tmp_path)
    part = tmp_path / "03" / "00000003.BIN.part"
    with part.open("r+b") as stream:
        stream.seek(1000)
        stream.write(b"\xff" * 16)

    fc.answer_reads_until = None
    receipt = await run(fc, tmp_path)
    assert not receipt["complete"]
    assert "CRC32" in receipt["files"][0]["error"]
    assert not part.exists()
    assert not (tmp_path / "03" / "00000003.BIN").exists()

    assert (await run(fc, tmp_path))["complete"]


async def test_session_left_by_a_dead_client_is_waited_out(
    fc, tmp_path, autojump_clock
):
    fc.stale_session = True
    receipt = await run(fc, tmp_path)
    assert receipt["complete"], receipt


async def test_cancellation_mid_transfer_still_restores(fc, tmp_path, autojump_clock):
    with trio.CancelScope() as scope:
        fc.on_read = lambda offset: offset > 10_000 and scope.cancel()
        await run(fc, tmp_path)
    assert scope.cancelled_caught
    assert fc.params["LOG_DISARMED"] == 1.0
    directory = tmp_path / "03"
    assert not recovery_state(fc.system_id).exists()
    receipt = json.loads(next(directory.glob("run-*.json")).read_text())
    assert receipt["log_disarmed"]["restore_verified"]
    assert not receipt["complete"]


async def test_original_from_an_interrupted_run_is_restored(
    fc, tmp_path, autojump_clock
):
    """A run over another link writes to another directory; the original
    saved by the run that died is found all the same."""
    with exclusive(tmp_path / "wifi", fc.system_id):
        recovery_state(fc.system_id).write_text('{"log_disarmed_original": 1.0}')
    fc.params["LOG_DISARMED"] = 0.0
    receipt = await run(fc, tmp_path)
    assert receipt["complete"], receipt
    assert receipt["log_disarmed"]["recovered_from_interrupted_run"]
    assert fc.params["LOG_DISARMED"] == 1.0
    assert not recovery_state(fc.system_id).exists()


async def test_battery_limit_refuses_and_stops(fc, tmp_path, autojump_clock):
    refused = await run(fc, tmp_path, min_battery_voltage=13.0)
    assert "below 13.0 V" in refused["error"]
    assert fc.param_writes == []

    def drain(offset):
        if offset > 5_000:
            fc.millivolts = 10_500
            fc.report_telemetry()

    fc.on_read = drain
    stopped = await run(fc, tmp_path, min_battery_voltage=11.0)
    assert "battery 10.5 V is below 11.0 V" in stopped["error"]
    assert not (tmp_path / "03" / "00000003.BIN").exists()
    assert fc.params["LOG_DISARMED"] == 1.0


async def test_arming_mid_collection_stops_the_transfer(fc, tmp_path, autojump_clock):
    def arm(offset):
        if offset > 5_000:
            fc.base_mode = 89 | 128
            fc.report_telemetry()

    fc.on_read = arm
    receipt = await run(fc, tmp_path)
    assert not receipt["complete"]
    assert "armed" in receipt["error"]
    assert not (tmp_path / "03" / "00000003.BIN").exists()
    assert fc.params["LOG_DISARMED"] == 1.0


async def test_verified_copy_is_reused_and_a_changed_one_is_kept(
    fc, tmp_path, autojump_clock
):
    assert (await run(fc, tmp_path))["complete"]
    again = await run(fc, tmp_path)
    assert again["complete"] and again["files"][0]["reused"]

    fc.files["00000003.BIN"] += b"later"
    changed = await run(fc, tmp_path)
    assert not changed["complete"]
    assert "changed on the flight controller" in changed["files"][0]["error"]
    assert (tmp_path / "03" / "00000003.BIN").stat().st_size == len(
        fc.files["00000003.BIN"]
    ) - 5


async def test_status_snapshots_are_bounded_and_end_with_a_receipt(
    fc, tmp_path, autojump_clock
):
    events = []
    async with collect_with_status(
        fc, request(tmp_path, latest=3), "03", 0.05
    ) as items:
        async for kind, data in items:
            events.append((kind, data))
    kinds = [kind for kind, _ in events]
    assert kinds[-1] == "receipt" and kinds.count("receipt") == 1
    snapshot = events[0][1]
    assert set(snapshot) == {
        "uav", "phase", "file", "files_done", "files_total", "bytes_done",
        "bytes_total", "rate_Bps", "eta_s", "battery_v", "error", "updated_at",
    }  # fmt: skip
    final = json.loads((tmp_path / "03" / "status.json").read_text())
    assert final["phase"] == "done" and final["files_done"] == 3


async def test_second_collection_of_a_vehicle_is_refused(fc, tmp_path, autojump_clock):
    other = CollectRequest(directory=tmp_path / "elsewhere", log_dir="logs")
    with exclusive(tmp_path / "03", fc.system_id):
        async with collect_with_status(fc, other, "03", 1) as items:
            events = [event async for event in items]
    assert events == [
        (
            "receipt",
            {
                "uav": "03",
                "complete": False,
                "error": "another collection is running for system 3",
            },
        )
    ]
    assert fc.param_writes == []
    assert not (tmp_path / "elsewhere" / "status.json").exists()


async def test_manifest_omits_a_copy_that_no_longer_matches(
    fc, tmp_path, autojump_clock
):
    assert (await run(fc, tmp_path, latest=2))["complete"]
    directory = tmp_path / "03"
    with (directory / "00000003.BIN").open("r+b") as stream:
        stream.truncate(100)
    assert not (await run(fc, tmp_path, latest=2))["complete"]
    manifest = json.loads((directory / "manifest.json").read_text())
    assert [f["file"] for f in manifest["files"]] == ["00000002.BIN"]


def test_server_session_matches_early_async_messages_to_receipts(capsys):
    session = ServerSession.__new__(ServerSession)
    session._uavs = ["03", "04"]
    session.receipts, session.results = {}, {}
    session._accept({"receipt": {"03": "r1"}, "error": {"04": "no such UAV"}})
    session._handle(
        {
            "type": "ASYNC-ST",
            "id": "r1",
            "progress": {"object": {"phase": "transferring"}},
        }
    )
    session._handle({"type": "ASYNC-RESP", "id": "r1", "result": {"complete": True}})
    assert session.results == {
        "03": {"complete": True},
        "04": {"complete": False, "error": "no such UAV"},
    }
    assert '"phase":"transferring"' in capsys.readouterr().out


BIG = 600_000
"""Bytes of a log that needs more than one 2000-packet burst."""

BOTH = pytest.mark.parametrize("method", ["log_data", "mavftp"])


def test_list_entry_follows_ardupilot_numbering_across_wraparound():
    numbers = [498, 499, 500, 1, 2]
    ids = [list_entry(n, numbers, 2, 500) for n in numbers]
    assert ids == [1, 2, 3, 4, 5]
    assert list_entry(7, [5, 7, 9], 9, 500) == 3


async def test_a_full_mavftp_burst_is_used(fc, tmp_path, autojump_clock):
    """ArduPilot 4.7 sends 2000 packets per burst; a client that keeps only
    the first 500 makes the flight controller send every byte four times."""
    fc.files["00000009.BIN"] = log_bytes(9, BIG)
    receipt = await run(fc, tmp_path, files=("00000009.BIN",), method="mavftp")
    assert receipt["complete"], receipt
    assert (tmp_path / "03" / "00000009.BIN").read_bytes() == fc.files["00000009.BIN"]
    assert fc.ftp_requests[OP.BURST_READ_FILE] == -(-BIG // (239 * 2000))
    assert receipt["files"][0]["method"] == "mavftp"
    assert receipt["files"][0]["rate_Bps"] > 0.95 * 239 / fc.packet_interval


async def test_mavftp_bursts_of_older_firmware_still_work(fc, tmp_path, autojump_clock):
    fc.burst_length = 500
    fc.files["00000009.BIN"] = log_bytes(9, BIG)
    receipt = await run(fc, tmp_path, files=("00000009.BIN",), method="mavftp")
    assert receipt["complete"], receipt
    assert fc.ftp_requests[OP.BURST_READ_FILE] == -(-BIG // (239 * 500))


async def test_log_data_moves_the_bytes_and_mavftp_verifies(
    fc, tmp_path, autojump_clock
):
    fc.files["00000009.BIN"] = log_bytes(9, BIG)
    fc.lastlog = 9
    receipt = await run(fc, tmp_path, latest=2, method="log_data")
    assert receipt["complete"], receipt
    assert [f["file"] for f in receipt["selected"]] == ["00000009.BIN", "00000003.BIN"]
    assert receipt["selected"][0]["log_id"] == 9
    assert receipt["selected"][0]["time_utc"].startswith("2025-11-24")
    assert {f["method"] for f in receipt["files"]} == {"log_data"}
    assert (tmp_path / "03" / "00000009.BIN").read_bytes() == fc.files["00000009.BIN"]
    assert fc.ftp_requests[OP.BURST_READ_FILE] == 0
    assert fc.ftp_requests[OP.CALC_FILE_CRC32] == 2
    assert receipt["files"][0]["rate_Bps"] > 0.95 * 90 / fc.log_data_interval
    assert fc.log_requests["data"] == -(-BIG // (4096 * 90)) + 1
    # No range waited for a timeout: one LOG_REQUEST_END before the entries,
    # one after each file.
    assert fc.log_requests["end"] == 3


async def test_lost_log_data_is_requested_again(fc, tmp_path, autojump_clock):
    fc.dropped_log_data = {0, 900, 9_000, 32_940}
    receipt = await run(fc, tmp_path, method="log_data")
    assert receipt["complete"], receipt
    assert not fc.dropped_log_data
    assert (tmp_path / "03" / "00000003.BIN").read_bytes() == fc.files["00000003.BIN"]


async def test_without_a_matching_log_entry_mavftp_moves_the_bytes(
    fc, tmp_path, autojump_clock
):
    fc.log_transfer_enabled = False
    receipt = await run(fc, tmp_path, method="log_data")
    assert receipt["complete"], receipt
    assert "no LOG_ENTRY" in receipt["selected"][0]["log_data_unavailable"]
    assert receipt["files"][0]["method"] == "mavftp"


async def test_a_log_entry_of_another_size_is_not_read_by_id(
    fc, tmp_path, autojump_clock
):
    fc._log_name = lambda log_id: "00000001.BIN"
    receipt = await run(fc, tmp_path, method="log_data")
    assert receipt["complete"], receipt
    assert "not 33000" in receipt["selected"][0]["log_data_unavailable"]
    assert receipt["files"][0]["method"] == "mavftp"


@BOTH
@pytest.mark.parametrize("downlink_only", [False, True])
async def test_link_drop_out_mid_transfer_recovers(
    fc, tmp_path, autojump_clock, method, downlink_only
):
    """While only the downlink is out, requests still reach the flight
    controller as it keeps sending; none may pile up behind it."""
    fc.files["00000009.BIN"] = log_bytes(9, BIG)

    def drop_link(offset):
        if offset > 200_000 and not fc.downlink_is_down() and not fc.on_read.done:
            fc.on_read.done = True
            until = trio.current_time() + 3
            if downlink_only:
                fc.downlink_down_until = until
            else:
                fc.link_down_until = until

    drop_link.done = False
    fc.on_read = drop_link
    receipt = await run(fc, tmp_path, files=("00000009.BIN",), method=method)
    assert receipt["complete"], receipt
    assert drop_link.done
    assert receipt["files"][0]["method"] == method
    assert (tmp_path / "03" / "00000009.BIN").read_bytes() == fc.files["00000009.BIN"]
    assert fc.log_requests["ignored while sending"] == 0
    assert fc.ftp_requests[OP.BURST_READ_FILE] <= (2 if method == "mavftp" else 0)


@BOTH
async def test_a_log_that_grows_while_read_is_not_published(
    fc, tmp_path, autojump_clock, method
):
    name = "00000003.BIN"

    def grow(offset):
        if offset > 10_000 and len(fc.files[name]) == 33_000:
            fc.files[name] += b"late flush" * 100

    fc.on_read = grow
    receipt = await run(fc, tmp_path, method=method)
    assert not receipt["complete"]
    assert receipt["files"][0]["status"] == "failed"
    assert not (tmp_path / "03" / name).exists()
    assert fc.params["LOG_DISARMED"] == 1.0

    fc.on_read = None
    again = await run(fc, tmp_path, method=method)
    assert again["complete"], again
    assert again["files"][0]["resumed_from_bytes"] == 0
    assert (tmp_path / "03" / name).read_bytes() == fc.files[name]


@BOTH
async def test_stall_resume_and_crc_on_either_method(
    fc, tmp_path, autojump_clock, method
):
    fc.answer_reads_until = 20_000
    first = await run(fc, tmp_path, method=method)
    assert "stalled" in first["error"]
    assert fc.params["LOG_DISARMED"] == 1.0

    fc.answer_reads_until = None
    fc.crc_override = 0x12345678
    mismatch = await run(fc, tmp_path, method=method)
    assert "CRC32" in mismatch["files"][0]["error"]
    assert not list((tmp_path / "03").glob("*.BIN*"))

    fc.crc_override = None
    fc.answer_reads_until = 20_000
    await run(fc, tmp_path, method=method)
    fc.answer_reads_until = None
    resumed = await run(fc, tmp_path, method=method)
    assert resumed["complete"], resumed
    assert resumed["files"][0]["resumed_from_bytes"] >= 19_000
    assert resumed["files"][0]["method"] == method


@BOTH
async def test_battery_floor_stops_either_method(fc, tmp_path, autojump_clock, method):
    def drain(offset):
        if offset > 5_000:
            fc.millivolts = 10_500
            fc.report_telemetry()

    fc.on_read = drain
    stopped = await run(fc, tmp_path, min_battery_voltage=11.0, method=method)
    assert "battery 10.5 V is below 11.0 V" in stopped["error"]
    assert not (tmp_path / "03" / "00000003.BIN").exists()
    assert fc.params["LOG_DISARMED"] == 1.0


async def test_listing_changes_nothing(fc, tmp_path, autojump_clock):
    receipt = await run(fc, tmp_path, latest=2, list_only=True)
    assert receipt["complete"], receipt
    assert [(f["file"], f["bytes"]) for f in receipt["selected"]] == [
        ("00000003.BIN", 33_000),
        ("00000002.BIN", 32_000),
    ]
    assert all("time_utc" in f for f in receipt["selected"])
    assert fc.param_writes == []
    assert receipt["files"] == []
    assert not list((tmp_path / "03").glob("*.BIN*"))


async def test_status_reports_progress_within_a_burst(fc, tmp_path, autojump_clock):
    fc.files["00000009.BIN"] = log_bytes(9, BIG)
    fc.lastlog = 9
    snapshots = []
    async with collect_with_status(fc, request(tmp_path), "03", 1) as items:
        async for kind, data in items:
            if kind == "status" and data["phase"] == "transferring":
                snapshots.append(data)
    assert len(snapshots) >= 3
    partial = [s for s in snapshots if 0 < s["bytes_done"] < BIG]
    assert partial and all(s["rate_Bps"] for s in partial[1:])
