"""Tests for the show frame that every show upload, `.skyc` and `.gdm` alike,
configures after the show file is in its slot: origin, orientation, altitude
reference and pad height offset in one command, all before the reload.
"""

import logging
from types import SimpleNamespace

from pytest import fixture, mark, raises
from test_ext_mavlink_show_replace import (
    CONFIG,
    FLAT,
    KINDS,
    SKYC_SHOW,
    RecordingFTP,
)
from trio import TooSlowError, current_time, move_on_after, sleep_forever

from flockwave.server.errors import NotSupportedError
from flockwave.server.ext.mavlink import driver as driver_module
from flockwave.server.ext.mavlink.driver import MAVLinkUAV
from flockwave.server.ext.mavlink.enums import MAVCommand, MAVModeFlag
from flockwave.server.ext.mavlink.errors import ParameterNotFoundError
from flockwave.server.ext.mavlink.show_slot import ShowUploadRefusedError
from flockwave.server.model.commands import Progress

VERSION = ("get", "SHOW_SLOT_VER")
READ_BACK = ("get", "SHOW_PAD_OFS_Z")
HEIGHT_READS = [READ_BACK, ("get", "SHOW_TKOFF_ERR_Z"), ("get", "SHOW_FOLLOW_ALT")]

#: the calls of an upload up to its failure at the read-back
UNTIL_READ_BACK = [VERSION, *HEIGHT_READS, ("slot",), ("command",), READ_BACK]
#: the settings of an upload after the height step
HEIGHT = {"amslReference": 100, "padHeightOffset": 0.31}


class FakeDrone:
    """The UAV operations that an upload uses, recorded in order."""

    def __init__(self):
        self.calls: list[tuple] = []
        self.command: tuple = ()
        #: whether the firmware knows the USER_2 command
        self.supports_command = True
        #: what the drone answers to a parameter read
        self.parameters: dict[str, float | Exception] = {
            "SHOW_SLOT_VER": 1.0,
            "SHOW_PAD_OFS_Z": 0.0,
            "SHOW_TKOFF_ERR_Z": 0.15,
            "SHOW_FOLLOW_ALT": 0.2,
        }
        #: what the read-back gives instead of what the command carried
        self.read_back: float | Exception | None = None
        #: what the operation of this name raises
        self.failures: dict[str, BaseException] = {}
        self.hangs = False
        #: whether the drone is armed at each look, the last one from then on
        self.armed = [False]

    def _record(self, name):
        self.calls.append((name,))
        if name in self.failures:
            raise self.failures[name]

    async def send_command_int(self, uav, command_id, *params):
        assert command_id == MAVCommand.USER_2
        self.calls.append(("command",))
        self.command = params
        if not self.supports_command:
            raise NotSupportedError
        stored = params[1] if self.read_back is None else self.read_back
        self.parameters["SHOW_PAD_OFS_Z"] = stored
        return True

    async def get_parameter(self, name, fetch=False):
        self.calls.append(("get", name))
        value = self.parameters[name]
        if isinstance(value, Exception):
            raise value
        return value

    async def set_parameter(self, name, value):
        self.calls.append(("set", name))

    async def write_show_slot(self, ftp, data):
        self._record("slot")
        yield Progress(percentage=0)

    async def configure_geofence(self, geofence):
        self._record("geofence")

    async def reload_show(self):
        self._record("reload")
        if self.hangs:
            await sleep_forever()

    async def remove_show(self):
        self._record("remove")
        if self.hangs:
            await sleep_forever()

    def get_last_message(self, type):
        armed = self.armed.pop(0) if len(self.armed) > 1 else self.armed[0]
        return SimpleNamespace(base_mode=MAVModeFlag.SAFETY_ARMED.value if armed else 0)


@fixture
def drone() -> FakeDrone:
    return FakeDrone()


@fixture
def uav(drone, monkeypatch) -> MAVLinkUAV:
    uav = MAVLinkUAV(
        "01",
        driver=SimpleNamespace(
            autopilot_factory=None,
            log=logging.getLogger("t"),
            send_command_int=drone.send_command_int,
        ),
    )
    uav.notify_updated = lambda: None
    for name in (
        "get_last_message",
        "get_parameter",
        "set_parameter",
        "configure_geofence",
        "reload_show",
        "remove_show",
    ):
        monkeypatch.setattr(uav, name, getattr(drone, name))
    monkeypatch.setattr(driver_module, "write_show_slot", drone.write_show_slot)
    monkeypatch.setattr(
        driver_module.MAVFTP,
        "for_uav",
        classmethod(lambda cls, _, **_kwargs: RecordingFTP([])),
    )
    return uav


async def upload(uav: MAVLinkUAV, kind: str, **settings) -> None:
    if kind == "gdm":
        async for _ in uav.upload_gdm_show(FLAT, {**CONFIG, **settings}):
            pass
    else:
        await uav.upload_show({**SKYC_SHOW, **settings})


@KINDS
@mark.parametrize("offset", [0.31, 0, -0.2])
async def test_pad_height_offset_goes_with_the_reference_and_is_read_back(
    uav, drone, kind, offset
):
    await upload(uav, kind, amslReference=100.5, padHeightOffset=offset)

    assert drone.command[1] == offset
    assert drone.command[6] == 100500
    assert drone.calls == [*UNTIL_READ_BACK, ("geofence",), ("reload",)]


@KINDS
@mark.parametrize("reference, encoded", [(100.5, 100500), (None, -32768000)])
async def test_without_pad_height_offset_nothing_is_read(
    uav, drone, kind, reference, encoded
):
    await upload(uav, kind, amslReference=reference)

    assert drone.command[1] == 0
    assert drone.command[6] == encoded
    assert drone.calls == [
        VERSION,
        ("slot",),
        ("command",),
        ("geofence",),
        ("reload",),
    ]


@mark.parametrize("reference, encoded", [(1.001, 1001), (-1.001, -1001), (0, 0)])
async def test_altitude_reference_is_rounded_to_millimetres(
    uav, drone, reference, encoded
):
    await upload(uav, "gdm", amslReference=reference)
    assert drone.command[6] == encoded


async def test_single_precision_is_no_difference(uav, drone):
    drone.read_back = 0.3100000023841858
    await upload(uav, "gdm", **HEIGHT)
    assert drone.calls[-1] == ("reload",)


@KINDS
@mark.parametrize("name", [name for _, name in HEIGHT_READS])
async def test_firmware_without_the_height_check_is_refused_before_the_write(
    uav, drone, kind, name
):
    drone.parameters[name] = ParameterNotFoundError(name)

    with raises(ShowUploadRefusedError, match=f"has no {name}") as info:
        await upload(uav, kind, **HEIGHT)

    assert info.value.code == "E_PAD_HEIGHT_UNSUPPORTED"
    assert ("slot",) not in drone.calls and ("command",) not in drone.calls


@mark.parametrize("name", ["SHOW_TKOFF_ERR_Z", "SHOW_FOLLOW_ALT"])
@mark.parametrize("value", [0.0, -0.1, float("nan")])
async def test_a_height_check_that_is_off_is_refused_before_the_write(
    uav, drone, name, value
):
    drone.parameters[name] = value

    with raises(ShowUploadRefusedError, match=f"{name} is .* above 0") as info:
        await upload(uav, "gdm", **HEIGHT)

    assert info.value.code == "E_PAD_HEIGHT_CHECK_OFF"
    assert ("slot",) not in drone.calls


async def test_a_lost_height_read_can_be_tried_again(uav, drone):
    drone.parameters["SHOW_TKOFF_ERR_Z"] = TooSlowError()

    with raises(RuntimeError, match="No reply .* SHOW_TKOFF_ERR_Z") as info:
        await upload(uav, "gdm", **HEIGHT)

    assert not isinstance(info.value, ShowUploadRefusedError)
    assert ("slot",) not in drone.calls


@mark.parametrize(
    "found, reason",
    [
        (0.0, "SHOW_PAD_OFS_Z = 0 m instead of 0.31 m"),
        (TooSlowError(), "No reply .* SHOW_PAD_OFS_Z"),
    ],
)
async def test_a_drone_that_did_not_take_the_offset_is_left_without_a_show(
    uav, drone, found, reason
):
    drone.read_back = found

    with raises(RuntimeError, match=reason):
        await upload(uav, "gdm", **HEIGHT)

    assert drone.calls == [*UNTIL_READ_BACK, ("remove",)]


@KINDS
@mark.parametrize("step", ["geofence", "reload"])
async def test_a_later_failure_leaves_the_drone_without_a_show(uav, drone, kind, step):
    drone.failures[step] = RuntimeError("the first failure")
    drone.failures["remove"] = RuntimeError("the second failure")

    with raises(RuntimeError, match="the first failure"):
        await upload(uav, kind, **HEIGHT)

    assert drone.calls[-2:] == [(step,), ("remove",)]


def refuse_height(drone):
    drone.parameters["SHOW_TKOFF_ERR_Z"] = 0.0


def refuse_slot(drone):
    drone.parameters["SHOW_SLOT_VER"] = 2.0


def lose_reply(drone):
    drone.parameters["SHOW_TKOFF_ERR_Z"] = TooSlowError()


def fail_write(drone):
    drone.failures["slot"] = RuntimeError("the write failed")


@KINDS
@mark.parametrize("fail", [refuse_height, refuse_slot, lose_reply, fail_write])
async def test_a_refused_upload_leaves_the_drone_without_its_old_show(
    uav, drone, kind, fail
):
    fail(drone)

    with raises(RuntimeError) as info:
        await upload(uav, kind, **HEIGHT)

    assert drone.calls[-1] == ("remove",)
    assert str(info.value).endswith(f". {driver_module.OLD_SHOW_REMOVED}")
    refused = fail in (refuse_height, refuse_slot)
    assert str(info.value).startswith("E_") == refused


async def test_the_error_says_when_the_old_show_could_not_be_removed(
    uav, drone, caplog
):
    refuse_height(drone)
    drone.failures["remove"] = TooSlowError()

    with raises(ShowUploadRefusedError) as info:
        await upload(uav, "gdm", **HEIGHT)

    assert info.value.code == "E_PAD_HEIGHT_CHECK_OFF"
    assert str(info.value).endswith(f". {driver_module.OLD_SHOW_MAY_REMAIN}")
    assert "could not remove it: no reply" in caplog.text


@mark.parametrize("armed", [[True], [False, True]])
async def test_an_armed_drone_keeps_its_show(uav, drone, armed):
    refuse_height(drone)
    drone.armed = armed

    with raises(ShowUploadRefusedError) as info:
        await upload(uav, "gdm", **HEIGHT)

    assert ("remove",) not in drone.calls
    assert str(info.value).endswith(f". {driver_module.OLD_SHOW_MAY_REMAIN}")


@KINDS
@mark.parametrize("fail", [refuse_slot, fail_write])
async def test_without_offset_a_failure_does_not_remove_the_show(
    uav, drone, kind, fail
):
    fail(drone)

    with raises(RuntimeError) as info:
        await upload(uav, kind, amslReference=100)

    assert ("remove",) not in drone.calls
    assert "old show" not in str(info.value)


@KINDS
async def test_without_offset_a_later_failure_does_not_remove_the_show(
    uav, drone, kind
):
    drone.failures["reload"] = RuntimeError("the first failure")

    with raises(RuntimeError, match="^the first failure$"):
        await upload(uav, kind, amslReference=100)

    assert ("remove",) not in drone.calls


async def test_a_cancelled_upload_removes_the_show_in_bounded_time(
    uav, drone, autojump_clock, caplog
):
    drone.hangs = True
    started = current_time()

    with move_on_after(1) as scope:
        await upload(uav, "gdm", **HEIGHT)

    assert scope.cancelled_caught
    assert drone.calls[-2:] == [("reload",), ("remove",)]
    assert current_time() - started == 1 + driver_module.SHOW_REMOVAL_TIMEOUT
    assert "could not remove it: no reply" in caplog.text


@KINDS
@mark.parametrize("offset", [float("nan"), float("inf"), "0.3", True])
async def test_invalid_offset_fails_before_touching_the_drone(uav, drone, kind, offset):
    with raises(ValueError, match="Invalid pad height offset"):
        await upload(uav, kind, amslReference=100, padHeightOffset=offset)
    assert drone.calls == []


@KINDS
@mark.parametrize("offset", [0.501, -0.501, 1e300])
async def test_too_large_offset_fails_before_touching_the_drone(
    uav, drone, kind, offset
):
    with raises(ValueError, match="beyond the limit of 0.5 m"):
        await upload(uav, kind, amslReference=100, padHeightOffset=offset)
    assert drone.calls == []


@mark.parametrize("offset", [0.5, -0.5])
async def test_offset_at_the_limit_is_sent(uav, drone, offset):
    await upload(uav, "gdm", amslReference=100, padHeightOffset=offset)
    assert drone.command[1] == offset


@KINDS
async def test_offset_without_reference_fails_before_touching_the_drone(
    uav, drone, kind
):
    with raises(ValueError, match="needs an altitude reference"):
        await upload(uav, kind, padHeightOffset=0.0)
    assert drone.calls == []


async def test_old_firmware_is_configured_with_parameters(uav, drone):
    drone.supports_command = False

    await upload(uav, "gdm")

    assert drone.calls == [
        VERSION,
        ("slot",),
        ("command",),
        ("set", "SHOW_ORIGIN_LAT"),
        ("set", "SHOW_ORIGIN_LNG"),
        ("set", "SHOW_ORIENTATION"),
        ("geofence",),
        ("reload",),
    ]


async def test_old_firmware_refuses_a_reference(uav, drone):
    drone.supports_command = False

    with raises(NotSupportedError, match="AMSL"):
        await upload(uav, "gdm", amslReference=100)

    assert drone.calls == [VERSION, ("slot",), ("command",)]
