"""What a survey commit writes: the survey ID, each anchor's ``UWB_LOC``
and range-check references, the further initiators when the request names
them, and the write itself.

The anchors are the only store. The survey ID continues the sequence the
known anchors hold, so a new server at a venue goes on where the last one
stopped, and every anchor of one commit gets the same ID. Nothing is rolled
back when an anchor misses the write: it keeps advertising the old ID or
none, the tags exclude it, and the same commit again brings it in.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Optional

import trio
from rtlslink import anchor_location
from rtlslink.anchor_location import AnchorLocation, StoredLocation

from flockwave.server.errors import FlockwaveError

from .anchor_lock import anchor_views
from .anchor_sleep import lacks_param
from .cell_settings import write_refusal
from .survey_fit import DirectedRange, SurveyFit
from .survey_group import Anchor, armed_refusal, device_params
from .survey_initiators import (
    LEADER_PARAMS,
    InitiatorPlan,
    initiators_refusal,
    leader_writes,
    plan_initiators,
    read_initiators,
    stored_leaders,
)
from .survey_view import newest_survey_id, stored_location

if TYPE_CHECKING:
    from .extension import RtlsExtension

__all__ = (
    "CONFIRM_TIMEOUT",
    "CommitRefused",
    "Plan",
    "commit_refusal",
    "next_survey_id",
    "plan_commit",
    "read_stored",
    "reference_values",
    "running_ids",
    "stored_positions",
    "write_locations",
)

#: how long a commit waits for the anchors to report the new survey ID, in
#: seconds. An anchor restarts its ranging once (about 0.3 s) and reports the
#: ID at once when it changes.
CONFIRM_TIMEOUT = 10.0

LOC_PARAM = anchor_location.PARAM

SURVEY_AGAIN = "Survey again"

_READ_TIMEOUT = 2.0

#: row 0 of an anchor's stored table: its stored initiator
_STORED_INITIATOR = "UWB_AN0_MAC"

#: the parameters that keep the range to each of the leaders of rounds 1 to
#: 3, the reference of the anchor's range check there (rtls-link-zephyr
#: ``docs/reference/anchor-health.md``, "Range check")
_REFERENCE_PARAMS = ("UWB_REF2_MM", "UWB_REF3_MM", "UWB_REF4_MM")

#: what a commit reads of an anchor besides ``UWB_LOC``
_COMMIT_READS = (_STORED_INITIATOR, *LEADER_PARAMS, *_REFERENCE_PARAMS)

#: what ``UWB_LOC`` carries of a coordinate: 24 bits of millimetres
_MAX_COORDINATE_M = 8388.0

Point = tuple[float, float, float]


def next_survey_id(stored: Iterable[int]) -> int:
    """The survey ID of a new commit: the first after the newest of the
    stored IDs, in 16-bit serial order, that no anchor stores; 1 without
    any. IDs spread over more than half the range have no newest one, so
    the one after it may be taken. 0 and 0xFFFF are skipped: no anchor
    advertises them."""
    taken = set(stored)
    if not taken:
        return 1
    candidate = newest_survey_id(sorted(taken))
    while True:
        candidate = 1 if candidate >= 0xFFFE else candidate + 1
        if candidate not in taken:
            return candidate


def stored_positions(ext: "RtlsExtension", ids: Sequence[int]) -> dict[int, Point]:
    """The position each of the live anchors ``ids`` stores, where it does."""
    devices = ext._require_protocol().devices
    positions = {}
    for system_id in ids:
        device = devices.get(system_id)
        stored = None if device is None else stored_location(device)
        if stored is not None:
            positions[system_id] = stored.location.ned_m
    return positions


def known_survey_ids(ext: "RtlsExtension") -> list[int]:
    """The survey ID of every known anchor that stores one; an offline
    anchor's as it was last read."""
    devices = ext._require_protocol().devices
    ids = []
    for view in anchor_views(ext):
        system_id = view["systemId"]
        device = devices.get(system_id) or ext._lost.get(system_id)
        stored = None if device is None else stored_location(device)
        if stored is not None:
            ids.append(stored.location.survey_id)
    return ids


async def read_stored(
    ext: "RtlsExtension", ids: Sequence[int], *, fresh: bool
) -> list[int]:
    """Reads what a fit and a commit need of the live anchors ``ids`` into
    their parameter caches: the stored location, again when ``fresh`` asks,
    and the initiators with their references where not cached. Returns the anchors
    whose stored location did not come: what they hold is not known, unless
    their parameter list shows they have no such parameter."""
    devices = ext._require_protocol().devices
    unread: list[int] = []

    async def read(system_id: int, name: str) -> None:
        try:
            await ext.get_param(system_id, name, timeout=_READ_TIMEOUT)
        except trio.TooSlowError:
            if name == LOC_PARAM:
                unread.append(system_id)
        except KeyError:
            pass

    async with trio.open_nursery() as nursery:
        for system_id in ids:
            device = devices.get(system_id)
            if device is None:
                continue
            for name in (LOC_PARAM, *_COMMIT_READS):
                wanted = name not in device.params or (fresh and name == LOC_PARAM)
                if wanted and not lacks_param(device, name):
                    nursery.start_soon(read, system_id, name)
    return sorted(unread)


def _stored_values(ext: "RtlsExtension", ids: Sequence[int]) -> dict[int, str]:
    """The ``UWB_LOC`` value each of the anchors ``ids`` holds, as cached."""
    from .extension import _decoded_device_params

    devices = ext._require_protocol().devices
    values = {}
    for system_id in ids:
        device = devices.get(system_id)
        cached = _decoded_device_params(device, (LOC_PARAM,)) if device else {}
        values[system_id] = str(cached.get(LOC_PARAM, ""))
    return values


class CommitRefused(FlockwaveError):
    """A commit cannot be written; the message is the reason."""


@dataclass(frozen=True)
class Plan:
    """What a commit writes, kept so that a commit an anchor missed is sent
    again unchanged."""

    survey_id: int
    #: the ``UWB_LOC`` value of each anchor of the group
    values: dict[int, str]
    #: the references to the leaders of rounds 1 to 3 of each anchor, by
    #: parameter, those its firmware has
    references: dict[int, dict[str, int]]
    #: what each of them held when the plan was made
    before: dict[int, str]
    #: the further initiators; None leaves the stored ones
    initiators: Optional[InitiatorPlan] = None

    def serves(self, initiators: Optional[Sequence[int]]) -> bool:
        """Whether a commit that names these further initiators, or none, is
        this one sent again."""
        return initiators is None or (
            self.initiators is not None and self.initiators.ids == tuple(initiators)
        )


def _not_read(ext: "RtlsExtension", unread: Sequence[int]) -> Optional[str]:
    names = {view["systemId"]: view["name"] for view in anchor_views(ext)}
    if not unread:
        return None
    return f"{names[unread[0]]}: its stored survey could not be read"


def _may_lack_references(ext: "RtlsExtension", system_id: int) -> bool:
    """Whether a reference parameter of an anchor is not cached and its
    firmware is not known to have none."""
    device = ext._require_protocol().devices.get(system_id)
    return device is None or any(
        name not in device.params and not lacks_param(device, name)
        for name in _REFERENCE_PARAMS
    )


async def _check_initiators(
    ext: "RtlsExtension", anchors: Sequence[Anchor], initiators: Sequence[int]
) -> None:
    """Refuses further initiators before anything is written: when an anchor
    would not take them, as anchors that disagree on the list disturb each
    other's rounds, or when it may have a reference parameter that was not
    read, as the commit would then leave that reference out.

    Raises:
        CommitRefused: with the reason
    """
    names = {anchor.system_id: anchor.name for anchor in anchors}
    unread = await read_initiators(ext, list(names), timeout=_READ_TIMEOUT)
    if unread:
        raise CommitRefused(f"{names[unread[0]]}: its initiators could not be read")
    for system_id, name in names.items():
        if _may_lack_references(ext, system_id):
            raise CommitRefused(f"{name}: its range references could not be read")
    reason = initiators_refusal(ext, anchors, initiators)
    if reason is not None:
        raise CommitRefused(reason)


async def plan_commit(
    ext: "RtlsExtension",
    anchors: Sequence[Anchor],
    fit: SurveyFit,
    measurements: Mapping[tuple[int, int], DirectedRange],
    held: Optional[Plan],
    initiators: Optional[Sequence[int]] = None,
) -> Plan:
    """The plan of a commit, from what the anchors store now. ``initiators``
    are the further initiators it gives the cell; None leaves the stored ones.

    A new plan takes the next survey ID, which needs the stored ID of every
    online anchor. A plan ``held`` from a commit an anchor missed is taken
    again only while every anchor of the group holds either its value or
    what it held before: anything else was written since, and the plan
    would overwrite it.

    Raises:
        CommitRefused: a stored value could not be read, an anchor cannot
            take the initiators, or the held plan is no longer the newest
            thing written.
    """
    ids = [anchor.system_id for anchor in anchors]
    if held is None:
        online = [view["systemId"] for view in anchor_views(ext) if view["online"]]
        reason = _not_read(ext, await read_stored(ext, online, fresh=True))
        if reason is not None:
            raise CommitRefused(reason)
        survey_id = next_survey_id(known_survey_ids(ext))
        values = location_values(ext, anchors, fit, measurements, survey_id)
        chosen = None
        if initiators is not None:
            await _check_initiators(ext, anchors, initiators)
            chosen = plan_initiators(ext, anchors, initiators)
        references = reference_values(
            ext, anchors, measurements, None if chosen is None else chosen.macs
        )
        before = _stored_values(ext, ids)
        return Plan(survey_id, values, references, before, chosen)
    reason = _not_read(ext, await read_stored(ext, ids, fresh=True))
    if reason is not None:
        raise CommitRefused(reason)
    stored = _stored_values(ext, ids)
    if any(stored[i] not in (held.values[i], held.before[i]) for i in ids):
        raise CommitRefused(SURVEY_AGAIN)
    if held.initiators is not None:
        await _check_initiators(ext, anchors, held.initiators.ids)
    return held


def commit_refusal(
    ext: "RtlsExtension",
    anchors: Sequence[Anchor],
    fit: SurveyFit,
    *,
    lost: bool,
    rebooted: Sequence[str],
    retry: bool,
) -> Optional[str]:
    """Why a held fit cannot be written now, if it cannot. A fit is no
    longer the cell's when an anchor was ``lost`` by the server or
    ``rebooted`` (by name) since the measurement: either may have been
    carried away while off. The ``retry``
    of a commit an anchor missed takes an anchor that was lost when it is
    back and reports, which tells whether it rebooted."""
    devices = ext._require_protocol().devices
    offline = [a.name for a in anchors if a.system_id not in devices]
    if rebooted:
        return f"{rebooted[0]} restarted since it was surveyed; survey again"
    if not retry and (lost or offline):
        return SURVEY_AGAIN
    if offline:
        return f"{offline[0]} is offline"
    silent = [a.name for a in anchors if ext._fresh_stats(a.system_id) is None]
    if retry and silent:
        return f"Still waiting for {silent[0]} to report"
    if ext._cell_applying:
        return "An apply is running"
    if any(
        abs(coordinate) >= _MAX_COORDINATE_M
        for report in fit.anchors.values()
        for coordinate in report.position
    ):
        return "A fitted position is farther than an anchor can store"
    return write_refusal(ext) or armed_refusal(ext)


def _reference_mm(
    measurements: Mapping[tuple[int, int], DirectedRange],
    initiator: int,
    responder: int,
) -> int:
    """The range ``responder`` measured in the step ``initiator`` led, mm; 0
    when that range is missing or unusable, which no step has for an anchor
    to itself or to an anchor out of the group."""
    measured = measurements.get((initiator, responder))
    if measured is None or not measured.usable:
        return 0
    return round(measured.range_m * 1000)


def location_values(
    ext: "RtlsExtension",
    anchors: Sequence[Anchor],
    fit: SurveyFit,
    measurements: Mapping[tuple[int, int], DirectedRange],
    survey_id: int,
) -> dict[int, str]:
    """The ``UWB_LOC`` value of each anchor: its fitted position, the
    survey ID, the planar flag and its reference to its stored initiator."""
    from .extension import _decoded_device_params

    devices = ext._require_protocol().devices
    by_mac = {anchor.mac: anchor.system_id for anchor in anchors}
    values = {}
    for anchor in anchors:
        device = devices.get(anchor.system_id)
        params = _decoded_device_params(device, (_STORED_INITIATOR,)) if device else {}
        initiator = by_mac.get(params.get(_STORED_INITIATOR, 0), 0)
        reference_mm = _reference_mm(measurements, initiator, anchor.system_id)
        north, east, down = fit.anchors[anchor.system_id].position
        location = AnchorLocation.from_metres(
            north, east, down, survey_id, planar=fit.planar
        )
        values[anchor.system_id] = anchor_location.encode_param(
            StoredLocation(location, reference_mm)
        )
    return values


def reference_values(
    ext: "RtlsExtension",
    anchors: Sequence[Anchor],
    measurements: Mapping[tuple[int, int], DirectedRange],
    leaders: Optional[Sequence[int]] = None,
) -> dict[int, dict[str, int]]:
    """Each anchor's references to the leaders of rounds 1 to 3, by the
    parameter that keeps each; 0 for a round without a leader. The leaders
    are the UWB MACs ``leaders``, or those the anchor's parameters name. Only
    the parameters its firmware has: one that ranges to a single initiator
    keeps none."""
    by_mac = {anchor.mac: anchor.system_id for anchor in anchors}
    values: dict[int, dict[str, int]] = {}
    for anchor in anchors:
        params = device_params(ext, anchor.system_id)
        macs = stored_leaders(params) if leaders is None else leaders
        values[anchor.system_id] = {
            reference: _reference_mm(measurements, by_mac.get(mac, 0), anchor.system_id)
            for mac, reference in zip(macs, _REFERENCE_PARAMS, strict=True)
            if reference in params
        }
    return values


def _anchor_writes(
    ext: "RtlsExtension", system_id: int, plan: Plan
) -> Iterator[tuple[str, Any, str, str]]:
    """What a commit writes one anchor, in order: name, value, type, and what
    it is to the operator. A new leader comes before the references: the
    anchor clears the reference of the round with it."""
    if plan.initiators is not None:
        stored = stored_leaders(device_params(ext, system_id))
        for name, mac in leader_writes(stored, plan.initiators.macs):
            yield name, mac, "uint16", "initiators"
    for name, value in plan.references[system_id].items():
        yield name, value, "uint32", "range reference"
    yield LOC_PARAM, plan.values[system_id], "custom", "position"


async def write_locations(
    ext: "RtlsExtension", anchors: Sequence[Anchor], plan: Plan
) -> dict[str, dict[str, Any]]:
    """Writes every anchor its initiators, its references and then its
    position, all anchors at once; the ``results`` of the commit. A write
    counts when its ack is accepted and echoes the value. An anchor that
    misses one is not given its position: it would advertise the new survey
    and check its range against the old one's reference."""
    results: dict[str, dict[str, Any]] = {}

    async def failure(
        anchor: Anchor, name: str, value: Any, kind: str, what: str
    ) -> Optional[str]:
        try:
            ack = await ext.set_param(anchor.system_id, name, value, kind, exact=True)
        except trio.TooSlowError:
            return f"{anchor.name}: no answer"
        except KeyError:
            return f"{anchor.name} is offline"
        return None if ack["accepted"] else f"{anchor.name} refused its {what}"

    async def write(anchor: Anchor) -> None:
        result = {"written": "changed"}
        for step in list(_anchor_writes(ext, anchor.system_id, plan)):
            detail = await failure(anchor, *step)
            if detail is not None:
                result = {"written": "failed", "detail": detail}
                break
        results[str(anchor.system_id)] = result

    async with trio.open_nursery() as nursery:
        for anchor in anchors:
            nursery.start_soon(write, anchor)
    return results


def running_ids(
    ext: "RtlsExtension", anchors: Sequence[Anchor], survey_id: int
) -> list[int]:
    """The anchors whose ``sid`` stat reports ``survey_id``."""
    return [
        anchor.system_id
        for anchor in anchors
        if (ext._fresh_stats(anchor.system_id) or {}).get("surveyId") == survey_id
    ]
