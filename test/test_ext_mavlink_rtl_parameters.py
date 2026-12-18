"""The Safety settings write the return-to-home parameters the firmware has:
ArduCopter 4.7 renamed RTL_ALT [cm] to RTL_ALT_M [m] and RTL_SPEED [cm/s] to
RTL_SPEED_MS [m/s], and a write to a name it does not have fails."""

import pytest

from flockwave.server.ext.mavlink.autopilots import ArduPilot
from flockwave.server.ext.mavlink.errors import ParameterNotFoundError
from flockwave.server.model.safety import SafetyConfigurationRequest


class ParameterStore:
    def __init__(self, names: set[str]):
        self.names = names
        self.written: dict[str, float] = {}

    async def get_parameter(self, name: str, fetch: bool = False) -> float:
        if name not in self.names:
            raise ParameterNotFoundError(name)
        return 0.0

    async def set_parameter(self, name: str, value: float) -> float:
        assert name in self.names
        self.written[name] = value
        return value


@pytest.mark.parametrize(
    "names, expected",
    [
        ({"RTL_ALT_M", "RTL_SPEED_MS"}, {"RTL_ALT_M": 2.5, "RTL_SPEED_MS": 1.0}),
        ({"RTL_ALT", "RTL_SPEED"}, {"RTL_ALT": 250, "RTL_SPEED": 100}),
    ],
)
async def test_safety_settings_write_the_rth_parameters_the_firmware_has(
    names, expected
):
    uav = ParameterStore(names)

    await ArduPilot().configure_safety(
        uav,
        SafetyConfigurationRequest(
            return_to_home_altitude=2.5, return_to_home_speed=1.0
        ),
    )

    assert uav.written == expected
