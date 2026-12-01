"""Read, compare and apply flight-controller parameters across drones.

Pure logic over a ``ParamLink``; the command line in ``cli.py`` provides one
that goes through a running Axio Server.
"""

from __future__ import annotations

import math
import re
from collections.abc import Callable, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from struct import pack, unpack
from typing import Any, Literal, Protocol

import trio

__all__ = (
    "PROFILES",
    "NAV_TUNING",
    "RC_SWITCHES",
    "Change",
    "DronePlan",
    "ParamLink",
    "Snapshot",
    "apply",
    "mark_deadline",
    "desired_from_json",
    "plan",
    "read",
    "same_wire_value",
    "shortest",
)

RC_SWITCHES = (
    "FLTMODE_CH",
    *(f"FLTMODE{i}" for i in range(1, 7)),
    *(f"RC{i}_OPTION" for i in range(1, 17)),
    "RCMAP_ROLL",
    "RCMAP_PITCH",
    "RCMAP_THROTTLE",
    "RCMAP_YAW",
)
"""Flight-mode switch, RC channel options and stick mapping."""

NAV_TUNING = (
    "AHRS_EKF_TYPE",
    "EK3_SRC1_POSXY",
    "EK3_SRC1_POSZ",
    "EK3_SRC1_VELXY",
    "EK3_SRC1_VELZ",
    "VISO_TYPE",
    "VISO_DELAY_MS",
    "VISO_POS_M_NSE",
    "VISO_YAW_M_NSE",
    "WPNAV_SPEED",
    "WPNAV_ACCEL",
    "WPNAV_SPEED_UP",
    "WPNAV_SPEED_DN",
    "LOIT_SPEED",
    "LOIT_ACC_MAX",
    "LOIT_BRK_ACCEL",
    "PSC_POSXY_P",
    "PSC_VELXY_P",
    "PSC_VELXY_I",
    "PSC_VELXY_D",
    "ATC_ANG_RLL_P",
    "ATC_ANG_PIT_P",
    "ATC_ANG_YAW_P",
    "INS_GYRO_FILTER",
    "INS_ACCEL_FILTER",
)
"""Navigation and tuning parameters that X-RTLS-VERIFY compares across drones."""

PROFILES = {"rc-switches": RC_SWITCHES, "nav-tuning": NAV_TUNING}

MAX_PARALLEL_DRONES = 8

LINK_ERRORS = (
    OSError,
    RuntimeError,
    trio.BrokenResourceError,
    trio.ClosedResourceError,
    trio.EndOfChannel,
)
"""What a lost or refusing server connection raises."""

_NAME = re.compile(r"^[A-Z0-9_]{1,16}$")


def check_name(name: str) -> str:
    if not _NAME.match(name):
        raise ValueError(
            f"{name!r} is not an ArduPilot parameter name "
            "(A-Z, 0-9, _; at most 16 characters)"
        )
    return name


def float32(value: float) -> float:
    return unpack("<f", pack("<f", value))[0]


def same_wire_value(a: float, b: float) -> bool:
    """Whether two values travel as the same 32-bit MAVLink float."""
    return pack("<f", a) == pack("<f", b)


def check_value(name: str, value: object) -> float:
    """A value the MAVLink float wire carries without silent loss."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name}: {value!r} is not a number")
    if not math.isfinite(value):
        raise ValueError(f"{name}: {value!r} is not finite")
    try:
        wire = float32(value)
    except OverflowError:
        raise ValueError(f"{name}: {value!r} does not fit a 32-bit float") from None
    if float(value).is_integer() and wire != value:
        raise ValueError(
            f"{name}: integer {value!r} is not exact on the MAVLink float wire "
            f"(the drone would store {wire:.0f})"
        )
    return float(value)


def shortest(value: float) -> float:
    """The shortest decimal that is the same 32-bit wire value."""
    for digits in range(6, 10):
        candidate = float(f"{value:.{digits}g}")
        if same_wire_value(candidate, value):
            return candidate
    return value


def desired_from_json(data: object) -> dict[str, float]:
    """A ``{NAME: number}`` object, in file order; the order is the write order."""
    if not isinstance(data, dict) or not data:
        raise ValueError("values file must be a non-empty JSON object {NAME: number}")
    desired: dict[str, float] = {}
    for key, value in data.items():
        name = check_name(str(key).upper())
        if name in desired:
            raise ValueError(f"{name} appears twice")
        desired[name] = check_value(name, value)
    return desired


class ParamLink(Protocol):
    async def read(
        self, uavs: list[str], name: str
    ) -> tuple[dict[str, Any], dict[str, str]]:
        """One parameter from several drones: ``(values, errors)`` by UAV."""
        ...

    async def write(self, uav: str, name: str, value: float) -> str | None:
        """Sets one parameter; returns the server's error, if any."""
        ...


@dataclass
class Snapshot:
    values: dict[str, dict[str, float]] = field(default_factory=dict)
    errors: dict[str, dict[str, str]] = field(default_factory=dict)

    def complete_for(self, uav: str) -> bool:
        return not self.errors.get(uav)


async def read(
    link: ParamLink, uavs: Sequence[str], names: Sequence[str], snapshot: Snapshot
) -> Snapshot:
    """Fills ``snapshot`` name by name, so a deadline keeps what was read."""
    for uav in uavs:
        snapshot.values.setdefault(uav, {})
        snapshot.errors.setdefault(uav, {}).update(
            dict.fromkeys(names, "not read before the deadline")
        )
    for name in names:
        values, errors = await link.read(list(uavs), name)
        for uav in uavs:
            value = values.get(uav)
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                snapshot.values[uav][name] = float(value)
                snapshot.errors[uav].pop(name, None)
            else:
                snapshot.errors[uav][name] = str(
                    errors.get(uav) or f"unexpected value {value!r}"
                )
    return snapshot


ChangeStatus = Literal["applied", "failed", "unverified", "not-attempted"]


@dataclass
class Change:
    name: str
    before: float
    desired: float
    status: ChangeStatus = "not-attempted"
    actual: float | None = None
    error: str | None = None


@dataclass
class DronePlan:
    uav: str
    before: dict[str, float]
    changes: list[Change]
    blocked: dict[str, str] = field(default_factory=dict)
    """Why nothing may be written to this drone, by parameter."""
    error: str | None = None
    """Why applying stopped outside any one change (lost server connection)."""

    @property
    def status(self) -> str:
        if self.blocked:
            return "blocked"
        if not self.changes:
            return "unchanged"
        if all(c.status == "applied" for c in self.changes):
            return "applied"
        if self.error is None and all(
            c.status == "not-attempted" for c in self.changes
        ):
            return "differs"
        return "stopped"


def plan(
    uavs: Sequence[str], desired: dict[str, float], snapshot: Snapshot
) -> list[DronePlan]:
    """What ``apply`` writes to each drone, in ``desired`` order.

    A drone with an unreadable parameter is blocked as a whole: nothing is
    written to it.
    """
    plans = []
    for uav in uavs:
        before = snapshot.values.get(uav, {})
        blocked = {
            name: snapshot.errors.get(uav, {}).get(name, "not read")
            for name in desired
            if name not in before
        }
        changes = [
            Change(name, before[name], value)
            for name, value in desired.items()
            if not blocked and not same_wire_value(before[name], value)
        ]
        plans.append(DronePlan(uav, dict(before), changes, blocked))
    return plans


async def apply_drone(link: ParamLink, drone: DronePlan) -> None:
    """Writes the drone's changes in order, reading each one back; stops at
    the first change that is not verified."""
    if drone.blocked:
        return
    for change in drone.changes:
        change.status = "unverified"
        change.error = await link.write(drone.uav, change.name, change.desired)
        values, errors = await link.read([drone.uav], change.name)
        actual = values.get(drone.uav)
        if isinstance(actual, (int, float)) and not isinstance(actual, bool):
            change.actual = float(actual)
            if same_wire_value(change.actual, change.desired):
                change.status, change.error = "applied", None
                continue
            change.status = "failed"
            change.error = change.error or "read-back differs from the written value"
        else:
            readback = errors.get(drone.uav) or f"unexpected value {actual!r}"
            change.error = f"{change.error}; " if change.error else ""
            change.error += f"read-back failed: {readback}"
        return


async def apply(
    open_link: Callable[[], AbstractAsyncContextManager[ParamLink]],
    plans: Sequence[DronePlan],
) -> None:
    """Applies every drone's plan in parallel, one link per drone. On a
    deadline or a lost connection the change in flight stays ``unverified``."""
    limiter = trio.CapacityLimiter(MAX_PARALLEL_DRONES)

    async def one(drone: DronePlan) -> None:
        async with limiter:
            try:
                async with open_link() as link:
                    await apply_drone(link, drone)
            except LINK_ERRORS as error:
                drone.error = f"server connection: {error or type(error).__name__}"
                for change in drone.changes:
                    if change.status == "unverified" and change.error is None:
                        change.error = "connection lost; outcome unknown, read it back"

    async with trio.open_nursery() as nursery:
        for drone in plans:
            if drone.changes and not drone.blocked:
                nursery.start_soon(one, drone)


def mark_deadline(plans: Sequence[DronePlan]) -> None:
    for drone in plans:
        for change in drone.changes:
            if change.status == "unverified" and change.error is None:
                change.error = "deadline reached; outcome unknown, read it back"
