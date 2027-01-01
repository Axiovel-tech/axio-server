"""The time limit of a show upload runs from the last progress, not from the
start: a slow upload finishes, a dead link still ends it, and both leave the
drone's MAVFTP session closed."""

from types import SimpleNamespace

import trio
from pytest import fixture, mark

from flockwave.server.commands import CommandExecutionManager
from flockwave.server.ext.mavlink.driver import MAVLinkUAV
from flockwave.server.ext.mavlink.ftp import MAVFTPMessage, MAVFTPOpCode
from flockwave.server.show.utils import crc32_mavftp

TIME_LIMIT = 90
SHOW = bytes(range(250)) * 120
WITH_HEIGHT = {"amslReference": 100.5, "padHeightOffset": 0.1}
CONFIG = {
    "coordinateSystem": {"type": "nwu", "origin": [2, 41], "orientation": "0"},
    "geofence": {"version": 1, "enabled": True, "polygons": [], "rallyPoints": []},
}


class SlowDrone:
    """Answers every MAVFTP request after one second, until ``dies_after``
    bytes of the file have arrived."""

    def __init__(self, dies_after: float = float("inf")):
        self.dies_after = dies_after
        self.file = b""
        self.opcodes: list[int] = []
        self.removed_after: int | None = None
        self._answers: dict[int, tuple[float, bytes]] = {}

    async def send_packet(self, spec, target, **kwds):
        payload = bytes(spec[1]["payload"])
        seq, opcode, size = payload[0] | payload[1] << 8, payload[3], payload[4]
        if seq not in self._answers:
            self.opcodes.append(opcode)
            data = self._execute(opcode, payload[12 : 12 + size])
            self._answers[seq] = trio.current_time() + 1, data
        if len(self.file) >= self.dies_after:
            await trio.sleep_forever()
        answer_at, data = self._answers[seq]
        await trio.sleep_until(answer_at)
        reply = MAVFTPMessage(MAVFTPOpCode.ACK, data=data)
        return SimpleNamespace(payload=reply.encode((seq + 1) % 65536))

    def _execute(self, opcode: int, data: bytes) -> bytes:
        if opcode == MAVFTPOpCode.WRITE_FILE:
            self.file += data
        elif opcode == MAVFTPOpCode.CALC_FILE_CRC32:
            return crc32_mavftp(self.file).to_bytes(4, "little")
        return b""


@fixture
async def manager(nursery):
    manager = CommandExecutionManager(timeout=TIME_LIMIT)
    nursery.start_soon(manager.run)
    return manager


@fixture
def make_uav(monkeypatch):
    async def nothing(*args, **kwds):
        pass

    def make(drone: SlowDrone) -> MAVLinkUAV:
        driver = SimpleNamespace(autopilot_factory=None, send_packet=drone.send_packet)
        uav = MAVLinkUAV("01", driver=driver)
        monkeypatch.setattr(uav, "_ensure_disarmed_for_show_upload", lambda: None)
        monkeypatch.setattr(uav, "_ensure_show_slot_supported", nothing)
        monkeypatch.setattr(uav, "_configure_show_frame_and_reload", nothing)
        monkeypatch.setattr(uav, "_ensure_pad_height_checked", nothing)

        async def remove_show():
            drone.removed_after = drone.opcodes[-1]

        monkeypatch.setattr(uav, "remove_show", remove_show)
        return uav

    return make


async def start(manager, uav, **settings):
    status = manager.new()
    upload = uav.upload_gdm_show(SHOW, {**CONFIG, **settings})
    await manager.mark_as_clients_notified(status.id, upload)
    return status


async def wait_for_end(manager, status, uav) -> float:
    """Returns how long the upload took, after its MAVFTP session is closed."""
    started_at = trio.current_time()
    while manager.is_valid_receipt_id(status.id):
        await trio.sleep(1)
    duration = trio.current_time() - started_at
    with trio.fail_after(15):
        async with uav.mavftp_lock:
            return duration


async def test_slow_upload_outlasts_the_time_limit(manager, make_uav, autojump_clock):
    drone = SlowDrone()
    uav = make_uav(drone)
    status = await start(manager, uav)
    assert await wait_for_end(manager, status, uav) > TIME_LIMIT
    assert status.finished and not status.error
    assert drone.file == SHOW


async def test_dead_link_ends_the_upload(manager, make_uav, autojump_clock):
    drone = SlowDrone(dies_after=5000)
    uav = make_uav(drone)
    status = await start(manager, uav)
    assert await wait_for_end(manager, status, uav) < TIME_LIMIT + 40
    assert not status.finished
    assert drone.opcodes[-1] == MAVFTPOpCode.RESET_SESSIONS


async def test_cancelled_upload_closes_the_session(manager, make_uav, autojump_clock):
    drone = SlowDrone()
    uav = make_uav(drone)
    status = await start(manager, uav)
    await trio.sleep(20)
    manager.cancel(status.id)
    await wait_for_end(manager, status, uav)
    assert status.was_cancelled_by_user
    assert drone.opcodes[-1] == MAVFTPOpCode.RESET_SESSIONS


async def test_upload_closed_between_updates_closes_the_session(
    make_uav, autojump_clock
):
    drone = SlowDrone()
    uav = make_uav(drone)
    upload = uav.upload_gdm_show(SHOW, CONFIG)
    await anext(upload)
    assert uav.mavftp_lock.locked()
    await upload.aclose()
    assert not uav.mavftp_lock.locked()
    assert drone.opcodes[-1] == MAVFTPOpCode.RESET_SESSIONS


async def test_cancelled_upload_with_a_height_removes_the_show_last(
    manager, make_uav, autojump_clock
):
    drone = SlowDrone()
    uav = make_uav(drone)
    status = await start(manager, uav, **WITH_HEIGHT)
    await trio.sleep(20)
    manager.cancel(status.id)
    await wait_for_end(manager, status, uav)
    await trio.sleep(1)
    assert status.was_cancelled_by_user
    assert drone.removed_after == MAVFTPOpCode.RESET_SESSIONS


async def test_timed_out_upload_with_a_height_removes_the_show(
    manager, make_uav, autojump_clock
):
    drone = SlowDrone(dies_after=5000)
    uav = make_uav(drone)
    status = await start(manager, uav, **WITH_HEIGHT)
    await wait_for_end(manager, status, uav)
    await trio.sleep(1)
    assert not status.finished
    assert drone.removed_after == MAVFTPOpCode.RESET_SESSIONS


@mark.parametrize("settings, removed", [(WITH_HEIGHT, True), ({}, False)])
async def test_upload_closed_between_updates_removes_the_show_only_with_a_height(
    make_uav, autojump_clock, settings, removed
):
    drone = SlowDrone()
    uav = make_uav(drone)
    upload = uav.upload_gdm_show(SHOW, {**CONFIG, **settings})
    await anext(upload)
    await upload.aclose()
    assert not uav.mavftp_lock.locked()
    assert (drone.removed_after == MAVFTPOpCode.RESET_SESSIONS) == removed


async def test_slow_upload_with_a_height_outlasts_the_time_limit(
    manager, make_uav, autojump_clock
):
    drone = SlowDrone()
    uav = make_uav(drone)
    status = await start(manager, uav, **WITH_HEIGHT)
    assert await wait_for_end(manager, status, uav) > TIME_LIMIT
    assert status.finished and not status.error
    assert drone.removed_after is None
