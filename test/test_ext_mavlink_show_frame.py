"""Tests for the show frame that every show upload, `.skyc` and `.gdm` alike,
configures after the show file is in its slot: origin, orientation, altitude
reference and pad height offset in one command, all before the reload.
"""

import logging
from types import SimpleNamespace

from pytest import fixture, mark, raises
from test_ext_mavlink_show_replace import CONFIG, FLAT, KINDS, SKYC_SHOW
from trio import TooSlowError

from flockwave.server.errors import NotSupportedError
from flockwave.server.ext.mavlink.driver import MAVLinkUAV
from flockwave.server.ext.mavlink.enums import MAVCommand
from flockwave.server.ext.mavlink.errors import ParameterNotFoundError

READ_BACK = ("get", "SHOW_PAD_OFS_Z")


class FakeDrone:
    """The UAV operations that an upload uses, recorded in order."""

    def __init__(self):
        self.calls: list[tuple] = []
        self.command: tuple = ()
        #: whether the firmware knows the USER_2 command
        self.supports_command = True
        #: what a read of the offset gives; None: what the command carried
        self.offset: float | Exception | None = None

    async def send_command_int(self, uav, command_id, *params):
        assert command_id == MAVCommand.USER_2
        self.calls.append(("command",))
        self.command = params
        if not self.supports_command:
            raise NotSupportedError
        return True

    async def get_parameter(self, name, fetch=False):
        self.calls.append(("get", name))
        if isinstance(self.offset, Exception):
            raise self.offset
        return self.command[1] if self.offset is None else self.offset

    async def set_parameter(self, name, value):
        self.calls.append(("set", name))

    async def replace_show(self, data):
        self.calls.append(("slot",))

    async def configure_geofence(self, geofence):
        self.calls.append(("geofence",))

    async def reload_show(self):
        self.calls.append(("reload",))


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
    monkeypatch.setattr(uav, "_replace_show_in_slot", drone.replace_show)
    for name in ("get_parameter", "set_parameter", "configure_geofence", "reload_show"):
        monkeypatch.setattr(uav, name, getattr(drone, name))
    return uav


async def upload(uav: MAVLinkUAV, kind: str, **settings) -> None:
    if kind == "gdm":
        await uav.upload_gdm_show(FLAT, {**CONFIG, **settings})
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
    assert drone.calls == [
        ("slot",),
        ("command",),
        READ_BACK,
        ("geofence",),
        ("reload",),
    ]


@KINDS
@mark.parametrize("reference, encoded", [(100.5, 100500), (None, -32768000)])
async def test_without_pad_height_offset_nothing_is_read(
    uav, drone, kind, reference, encoded
):
    await upload(uav, kind, amslReference=reference)

    assert drone.command[1] == 0
    assert drone.command[6] == encoded
    assert drone.calls == [("slot",), ("command",), ("geofence",), ("reload",)]


@mark.parametrize("reference, encoded", [(1.001, 1001), (-1.001, -1001), (0, 0)])
async def test_altitude_reference_is_rounded_to_millimetres(
    uav, drone, reference, encoded
):
    await upload(uav, "gdm", amslReference=reference)
    assert drone.command[6] == encoded


async def test_single_precision_is_no_difference(uav, drone):
    drone.offset = 0.3100000023841858
    await upload(uav, "gdm", amslReference=100, padHeightOffset=0.31)
    assert drone.calls[-1] == ("reload",)


@mark.parametrize(
    "found, error, reason",
    [
        (0.0, RuntimeError, "SHOW_PAD_OFS_Z = 0 m instead of 0.31 m"),
        (
            ParameterNotFoundError("SHOW_PAD_OFS_Z"),
            NotSupportedError,
            "firmware has no SHOW_PAD_OFS_Z",
        ),
        (TooSlowError(), RuntimeError, "No reply .* SHOW_PAD_OFS_Z"),
    ],
)
async def test_a_drone_that_did_not_take_the_offset_is_not_reloaded(
    uav, drone, found, error, reason
):
    drone.offset = found

    with raises(error, match=reason):
        await upload(uav, "gdm", amslReference=100, padHeightOffset=0.31)

    assert drone.calls == [("slot",), ("command",), READ_BACK]


@KINDS
@mark.parametrize("offset", [float("nan"), float("inf"), 1e300, "0.3", True])
async def test_invalid_offset_fails_before_touching_the_drone(uav, drone, kind, offset):
    with raises(ValueError, match="Invalid pad height offset"):
        await upload(uav, kind, amslReference=100, padHeightOffset=offset)
    assert drone.calls == []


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
        await upload(uav, "gdm", amslReference=100, padHeightOffset=0.0)

    assert drone.calls == [("slot",), ("command",)]
