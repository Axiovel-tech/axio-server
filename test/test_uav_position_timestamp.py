"""``positionTimestamp`` in UAV-INF: the age of the position itself, which a
heartbeat does not renew."""

from types import SimpleNamespace

from flockwave.protocols.mavlink.introspection import import_dialect

from flockwave.server.ext.mavlink.autopilots import ArduPilot
from flockwave.server.ext.mavlink.driver import MAVLinkDriver, MAVLinkUAV
from flockwave.server.model import mixins
from flockwave.server.model import uav as uav_module

dialect = import_dialect("ardupilotmega")
LINK = dialect.MAVLink(None, srcSystem=17, srcComponent=1)


def _uav() -> MAVLinkUAV:
    driver = MAVLinkDriver()
    driver.autopilot_factory = ArduPilot
    driver.assume_data_streams_configured = True
    driver.run_in_background = lambda *args, **kwds: None  # type: ignore[assignment]
    uav = MAVLinkUAV("17", driver=driver)
    uav.notify_updated = lambda: None  # type: ignore[assignment]
    return uav


def _position():
    return SimpleNamespace(
        lat=413000000,
        lon=21000000,
        alt=98500,
        relative_alt=0,
        vx=0,
        vy=0,
        vz=0,
        hdg=0,
    )


def _heartbeat():
    message = dialect.MAVLink_heartbeat_message(
        type=dialect.MAV_TYPE_QUADROTOR,
        autopilot=dialect.MAV_AUTOPILOT_ARDUPILOTMEGA,
        base_mode=dialect.MAV_MODE_FLAG_CUSTOM_MODE_ENABLED,
        custom_mode=0,
        system_status=dialect.MAV_STATE_STANDBY,
        mavlink_version=3,
    )
    message.pack(LINK)
    return message


def test_a_heartbeat_does_not_renew_the_position(monkeypatch):
    now = 1000
    for module in (mixins, uav_module):
        monkeypatch.setattr(module, "get_current_unix_timestamp_msec", lambda: now)
    uav = _uav()
    assert "positionTimestamp" not in uav.status.json

    uav.handle_message_global_position_int(_position())
    now = 4000
    uav.handle_message_heartbeat(_heartbeat())
    assert uav.status.json["timestamp"] == 4000
    assert uav.status.json["positionTimestamp"] == 1000

    # the same place again is a new position all the same
    uav.handle_message_global_position_int(_position())
    assert uav.status.json["positionTimestamp"] == 4000
