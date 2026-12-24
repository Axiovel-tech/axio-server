"""The further initiators a survey commit gives the cell.

The time reference, row 0 of the anchors' table, leads round 0 and is never
changed here. The leaders of rounds 1 to 3 are ``UWB_INIT2_MAC`` to
``UWB_INIT4_MAC``, the same list on every anchor. Tags store none: they learn
the leaders on air. An anchor applies each write at once with a restart of its
ranging and refuses one that leaves a list with a gap or a repeated anchor,
or more rounds than ``UWB_BLOCK_MS`` holds (rtls-link-zephyr
``docs/reference/uwb-ranging.md``, "One to four initiators").
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from math import ceil
from typing import TYPE_CHECKING, Any, Optional

import trio

from .anchor_sleep import lacks_param
from .survey_group import Anchor, device_params

if TYPE_CHECKING:
    from .extension import RtlsExtension

__all__ = (
    "LEADER_PARAMS",
    "InitiatorPlan",
    "initiators_refusal",
    "leader_writes",
    "plan_initiators",
    "read_initiators",
    "stored_initiators",
    "stored_leaders",
)

#: the leaders of rounds 1 to 3
LEADER_PARAMS = ("UWB_INIT2_MAC", "UWB_INIT3_MAC", "UWB_INIT4_MAC")

_BLOCK_PARAM = "UWB_BLOCK_MS"
_SCHEDULE_PARAMS = (_BLOCK_PARAM, "UWB_SLOTS_RR", "UWB_SLOT_RSTU")
_RSTU_PER_MS = 1200


@dataclass(frozen=True)
class InitiatorPlan:
    """The further initiators a commit writes to every anchor of its group."""

    #: their system IDs, in round order
    ids: tuple[int, ...]
    #: the value of each of ``LEADER_PARAMS``, 0 for a round without a leader
    macs: tuple[int, ...]
    #: the anchors of the time reference's table that are not in the group
    #: and keep the list they store: UWB MAC -> system ID, None if not known
    left_out: dict[int, Optional[int]]

    @property
    def json(self) -> dict[str, Any]:
        return {
            "initiators": list(self.ids),
            "leftOut": [
                {"mac": mac, "device": device} for mac, device in self.left_out.items()
            ],
        }


async def read_initiators(
    ext: "RtlsExtension", ids: Sequence[int], *, timeout: float
) -> list[int]:
    """Reads the leaders and the schedule of the anchors ``ids`` into their
    parameter caches, always from the anchors: a write past this server
    leaves the cache old. Returns the anchors that did not answer."""
    devices = ext._require_protocol().devices
    unread: set[int] = set()

    async def read(system_id: int, name: str) -> None:
        try:
            await ext.get_param(system_id, name, timeout=timeout)
        except (KeyError, trio.TooSlowError):
            unread.add(system_id)

    async with trio.open_nursery() as nursery:
        for system_id in ids:
            device = devices.get(system_id)
            if device is None:
                unread.add(system_id)
                continue
            for name in (*LEADER_PARAMS, *_SCHEDULE_PARAMS):
                if not lacks_param(device, name):
                    nursery.start_soon(read, system_id, name)
    return sorted(unread)


def stored_leaders(params: Mapping[str, Any]) -> tuple[int, ...]:
    """The leaders of rounds 1 to 3 in an anchor's parameters."""
    return tuple(int(params.get(name) or 0) for name in LEADER_PARAMS)


def stored_initiators(params: Mapping[str, Any]) -> Optional[list[int]]:
    """The UWB MACs of the further initiators in an anchor's parameters, in
    round order; None while they are not known."""
    if LEADER_PARAMS[0] not in params:
        return None
    return [mac for mac in stored_leaders(params) if mac]


def leader_writes(
    stored: Sequence[int], target: Sequence[int]
) -> Iterator[tuple[str, int]]:
    """The writes that take an anchor from one list of leaders to another,
    each of which leaves a list the anchor accepts: the rounds after the first
    that differs are cleared from the last, then filled in order."""
    rounds = range(len(target))
    first = next((r for r in rounds if stored[r] != target[r]), None)
    if first is None:
        return
    for r in reversed(rounds[first + 1 :]):
        if stored[r]:
            yield LEADER_PARAMS[r], 0
    for r in rounds[first:]:
        if target[r] or r == first:
            yield LEADER_PARAMS[r], target[r]


def _time_reference(anchors: Sequence[Anchor]) -> Optional[Anchor]:
    return next((anchor for anchor in anchors if not anchor.boot_responder), None)


def _table(params: Mapping[str, Any]) -> list[int]:
    """The rows of an anchor's stored table that are read."""
    rows = range(int(params.get("UWB_AN_COUNT") or 0))
    return [int(params.get(f"UWB_AN{row}_MAC") or 0) for row in rows]


def _anchor_refusal(
    anchor: Anchor, params: Mapping[str, Any], leaders: Sequence[Anchor]
) -> Optional[str]:
    """Why ``anchor`` would refuse the list ``leaders``."""
    if any(name not in params for name in LEADER_PARAMS[: len(leaders)]):
        return f"{anchor.name}: its firmware has too few initiators"
    responders = _table(params)[1:]
    for leader in leaders:
        if responders.count(leader.mac) != 1:
            return f"{anchor.name}: {leader.name} is not one responder of its table"
    if not leaders:
        return None
    if any(not params.get(name) for name in _SCHEDULE_PARAMS):
        return f"{anchor.name}: its ranging schedule is not known"
    block, slots, slot = (int(params[name]) for name in _SCHEDULE_PARAMS)
    rounds = 1 + len(leaders)
    needed = ceil(rounds * slots * slot / _RSTU_PER_MS)
    if block < needed:
        return (
            f"{anchor.name}: {rounds} initiators need a block of {needed} ms, "
            f"not {block}; set {_BLOCK_PARAM} on every tag and anchor first"
        )
    return None


def initiators_refusal(
    ext: "RtlsExtension", anchors: Sequence[Anchor], ids: Sequence[int]
) -> Optional[str]:
    """Why the anchors cannot get the further initiators ``ids``, if they
    cannot."""
    reference = _time_reference(anchors)
    if reference is None:
        return "The time reference is not in the survey: it keeps its initiators"
    by_id = {anchor.system_id: anchor for anchor in anchors}
    for system_id in ids:
        if system_id not in by_id:
            return f"Initiator {system_id} is not in the survey"
        if system_id == reference.system_id:
            return f"{reference.name} is the time reference, always the first initiator"
    leaders = [by_id[system_id] for system_id in ids]
    for anchor in anchors:
        reason = _anchor_refusal(anchor, device_params(ext, anchor.system_id), leaders)
        if reason is not None:
            return reason
    return None


def plan_initiators(
    ext: "RtlsExtension", anchors: Sequence[Anchor], ids: Sequence[int]
) -> InitiatorPlan:
    """The plan for initiators that ``initiators_refusal()`` lets through."""
    macs = {anchor.system_id: anchor.mac for anchor in anchors}
    reference = _time_reference(anchors)
    table = _table(device_params(ext, reference.system_id)) if reference else []
    known = ext._anchor_system_ids()
    unused = len(LEADER_PARAMS) - len(ids)
    return InitiatorPlan(
        ids=tuple(ids),
        macs=(*(macs[system_id] for system_id in ids), *(0,) * unused),
        left_out={
            mac: known.get(mac) for mac in table if mac and mac not in macs.values()
        },
    )
