"""Hold puts ArduPilot drones in GUIDED without a target. ArduPilot ignores a
request for the mode it is already in, so a drone that is flying to a target in
GUIDED goes through BRAKE first; otherwise Hold would not stop it."""

from types import SimpleNamespace

import pytest
from flockwave.protocols.mavlink.introspection import import_dialect

from flockwave.server.errors import NotSupportedError
from flockwave.server.ext.mavlink.autopilots import PX4, ArduPilotWithSkybrush
from flockwave.server.ext.mavlink.driver import MAVLinkDriver, MAVLinkUAV
from flockwave.server.ext.mavlink.enums import MAVCommand, MAVResult
from flockwave.server.model.transport import TransportOptions

dialect = import_dialect("ardupilotmega")
LINK = dialect.MAVLink(None, srcSystem=7, srcComponent=1)
GUIDED, BRAKE, SHOW = 4, 17, 127
BROADCAST = TransportOptions.from_json({"broadcast": True})


def make(modes: dict[str, int], *, autopilot=ArduPilotWithSkybrush):
    """A driver with disarmed drones in the given modes that acknowledge every
    command; disarmed, so the flight mode is not confirmed from a heartbeat."""
    driver = MAVLinkDriver()
    driver.assume_data_streams_configured = True
    driver.run_in_background = lambda *args, **kwds: None  # type: ignore[assignment]
    sent, broadcasts = [], []

    async def send_packet(spec, target, wait_for_response=None, channel=None):
        assert spec[1]["command"] == MAVCommand.DO_SET_MODE
        sent.append((target.id, int(spec[1]["param2"])))
        return SimpleNamespace(command=spec[1]["command"], result=MAVResult.ACCEPTED)

    async def collect(spec, uavs, reply, *, timeout, channel=None):
        assert spec[1]["command"] == MAVCommand.DO_SET_MODE
        broadcasts.append(([uav.id for uav in uavs], int(spec[1]["param2"])))
        return {
            uav: SimpleNamespace(command=spec[1]["command"], result=MAVResult.ACCEPTED)
            for uav in uavs
        }

    driver.send_packet = send_packet  # type: ignore[assignment]
    driver.broadcast_packet_and_collect_replies = collect  # type: ignore[assignment]

    uavs = []
    for id, mode in modes.items():
        uav = MAVLinkUAV(id, driver=driver)
        uav._autopilot = autopilot()
        uav.notify_updated = lambda: None  # type: ignore[assignment]
        message = dialect.MAVLink_heartbeat_message(
            type=dialect.MAV_TYPE_QUADROTOR,
            autopilot=dialect.MAV_AUTOPILOT_ARDUPILOTMEGA,
            base_mode=dialect.MAV_MODE_FLAG_CUSTOM_MODE_ENABLED,
            custom_mode=mode,
            system_status=dialect.MAV_STATE_ACTIVE,
            mavlink_version=3,
        )
        message.pack(LINK)
        uav._store_message(message)
        uavs.append(uav)
    return driver, uavs, sent, broadcasts


async def test_hold_puts_a_drone_in_guided():
    driver, [uav], sent, _ = make({"7": SHOW})
    assert await driver.send_hover_signal([uav])[uav] is None
    assert sent == [("7", GUIDED)]


async def test_hold_stops_a_drone_that_flies_to_a_target_in_guided():
    driver, [uav], sent, _ = make({"7": GUIDED})
    assert await driver.send_hover_signal([uav])[uav] is None
    assert sent == [("7", BRAKE), ("7", GUIDED)]


async def test_broadcast_hold_sends_guided_and_stops_the_drones_already_in_it():
    driver, [show, flying_to], sent, broadcasts = make({"7": SHOW, "8": GUIDED})
    results = await driver.send_hover_signal([show, flying_to], transport=BROADCAST)
    assert results == {show: None, flying_to: None}
    assert broadcasts == [(["7"], GUIDED)]
    assert sent == [("8", BRAKE), ("8", GUIDED)]


async def test_hold_is_not_sent_to_a_px4_drone():
    driver, [uav], sent, _ = make({"7": 0}, autopilot=PX4)
    with pytest.raises(NotSupportedError):
        await driver.send_hover_signal([uav])[uav]
    assert sent == []
