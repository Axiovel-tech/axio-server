"""The two initiators a survey recommends, and the warnings on a choice.

A cell's initiator A leads round 0 and is its time reference: the whole
cell stops when A stops. An optional initiator B leads round 1. The rule
(AxioStack ``contracts/rtls-client-api.md``, "The recommendation"): A and
B are the two well-heard anchors that, between them, are closest to every
other anchor; A is the one on external power. It uses survey data only,
with no signal-level threshold and no venue parameter.

The firmware makes A the anchor in row 0 of the table (A0). The survey
cannot change that row, so the pick that can be committed is the rule
restricted to pairs that include A0; :func:`recommend` takes A0 as
``time_reference`` for it, and a warning names the anchor the free rule
would have made A.

Pure: no device I/O and nothing of the server's runtime.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from itertools import combinations
from typing import Any, Optional

from .survey_fit import DirectedRange

__all__ = (
    "HEARD_SHARE",
    "Choice",
    "choose",
    "Member",
    "Power",
    "Recommendation",
    "inlier_shares",
    "power_warnings",
    "recommend",
    "warnings",
)

#: a responder hears a leader well when it kept at least this share of the
#: commanded rounds as inliers
HEARD_SHARE = 0.9
#: geometry values within this fraction of the best count as equal, so that
#: a few centimetres of survey noise do not flip the pick
EQUAL = 0.05
#: two anchors whose heights differ by this much are one low and one high, m
TIER_M = 1.0
#: two anchors closer than this in plan view stand on one stand, m
SAME_STAND_M = 0.5
#: A and B closer than this share of the cell's largest anchor distance are
#: close together
CLOSE_SHARE = 0.5

EXTERNAL_INPUTS = ("usb", "usb-1.5a", "usb-3a", "poe")

Point = tuple[float, float, float]
#: ``(leader, responder)`` -> inlier share; a missing key is unverified
Shares = Mapping[tuple[int, int], float]


@dataclass(frozen=True)
class Power:
    """What an anchor reported of its power when the survey was fitted."""

    input: Optional[str] = None
    percent: Optional[float] = None
    voltage: Optional[float] = None
    warning: bool = False
    low: bool = False

    @property
    def external(self) -> bool:
        return self.input in EXTERNAL_INPUTS

    @classmethod
    def from_stats(cls, stats: Mapping[str, Any]) -> Power:
        return cls(
            input=stats.get("powerInput"),
            percent=stats.get("batteryPercent"),
            voltage=stats.get("batteryVoltage"),
            warning=bool(stats.get("batteryWarning")),
            low=bool(stats.get("lowBattery")),
        )


@dataclass(frozen=True)
class Member:
    """An anchor of the surveyed group: its fitted position, north, east,
    down in metres, and its power."""

    system_id: int
    mac: int
    position: Point
    power: Power = Power()

    @property
    def height(self) -> float:
        return -self.position[2]


@dataclass(frozen=True)
class Recommendation:
    """The pick: A, B, whether no pair passed the candidate filter, and what
    decided which of the two is A (``power``, ``heard``, ``low``, ``mac``, or
    ``time-reference`` when A is fixed)."""

    a: int
    b: int
    weak: bool
    role: str

    @property
    def json(self) -> dict[str, Any]:
        return {"a": self.a, "b": self.b, "weak": self.weak, "role": self.role}


def inlier_shares(
    measurements: Mapping[tuple[int, int], DirectedRange], rounds: int
) -> dict[tuple[int, int], float]:
    """Each measured direction's inliers over the commanded rounds."""
    return {
        link: min(1.0, measured.inliers / rounds)
        for link, measured in measurements.items()
    }


def _heard(shares: Shares, leader: int, responder: int) -> bool:
    return shares.get((leader, responder), 0.0) >= HEARD_SHARE


def _distance(a: Member, b: Member) -> float:
    return math.dist(a.position, b.position)


def _plan_distance(a: Member, b: Member) -> float:
    return math.dist(a.position[:2], b.position[:2])


def _qualifies(pair: tuple[Member, Member], members: Sequence[Member], shares: Shares):
    """A and B hear each other well, and every other anchor hears one of them
    well with neither direction unverified."""
    a, b = (m.system_id for m in pair)
    if not (_heard(shares, a, b) and _heard(shares, b, a)):
        return False
    return all(
        (a, k) in shares
        and (b, k) in shares
        and (_heard(shares, a, k) or _heard(shares, b, k))
        for k in (m.system_id for m in members)
        if k not in (a, b)
    )


def _weak_links(pair: tuple[Member, Member], members: Sequence[Member], shares: Shares):
    """The directions the pair leads that are not heard well."""
    return sum(
        not _heard(shares, leader.system_id, other.system_id)
        for leader in pair
        for other in members
        if other is not leader
    )


def _reach(pair: tuple[Member, Member], members: Sequence[Member]) -> float:
    """The largest distance from any anchor to its nearer initiator."""
    return max(min(_distance(m, pair[0]), _distance(m, pair[1])) for m in members)


def _near_best(pairs, value, *, highest=False):
    """The pairs whose ``value`` is within ``EQUAL`` of the best."""
    values = {pair: value(pair) for pair in pairs}
    if highest:
        best = max(values.values())
        return [p for p in pairs if values[p] >= (1 - EQUAL) * best]
    best = min(values.values())
    return [p for p in pairs if values[p] <= (1 + EQUAL) * best]


def _keep_if_any(pairs, test):
    kept = [pair for pair in pairs if test(pair)]
    return kept or pairs


def _leader_floor(member: Member, members: Sequence[Member], shares: Shares) -> float:
    """The lowest share of a responder in this anchor's own step."""
    return min(
        shares.get((member.system_id, other.system_id), 0.0)
        for other in members
        if other is not member
    )


def _roles(
    pair: tuple[Member, Member], members: Sequence[Member], shares: Shares
) -> tuple[Member, Member, str]:
    """A and B of a pair, and the first criterion that told them apart:
    external power, then the better heard, then the low one, then the
    lower MAC."""
    low = min(m.height for m in pair)
    criteria = (
        ("power", lambda m: not m.power.external),
        ("heard", lambda m: -_leader_floor(m, members, shares)),
        ("low", lambda m: m.height - low >= TIER_M),
        ("mac", lambda m: m.mac),
    )
    first, second = pair
    for name, key in criteria:
        if key(first) != key(second):
            a, b = sorted(pair, key=key)
            return a, b, name
    return first, second, "mac"


def recommend(
    members: Sequence[Member],
    shares: Shares,
    *,
    time_reference: Optional[int] = None,
) -> Optional[Recommendation]:
    """The rule's pick for a surveyed group; None with fewer than two
    anchors. ``time_reference`` fixes A and keeps only the pairs with it."""
    pairs = list(combinations(members, 2))
    if time_reference is not None:
        pairs = [p for p in pairs if time_reference in (m.system_id for m in p)]
    if not pairs:
        return None
    candidates = [p for p in pairs if _qualifies(p, members, shares)]
    weak = not candidates
    if weak:
        fewest = min(_weak_links(p, members, shares) for p in pairs)
        candidates = [p for p in pairs if _weak_links(p, members, shares) == fewest]
    candidates = _near_best(candidates, lambda p: _reach(p, members))
    fewest = min(_weak_links(p, members, shares) for p in candidates)
    candidates = [p for p in candidates if _weak_links(p, members, shares) == fewest]
    candidates = _keep_if_any(
        candidates, lambda p: abs(p[0].height - p[1].height) >= TIER_M
    )
    candidates = _near_best(candidates, lambda p: _distance(*p), highest=True)
    candidates = _keep_if_any(
        candidates, lambda p: p[0].power.external or p[1].power.external
    )
    pair = min(candidates, key=lambda p: sorted(m.mac for m in p))
    if time_reference is not None:
        a, b = sorted(pair, key=lambda m: m.system_id != time_reference)
        return Recommendation(a.system_id, b.system_id, weak, "time-reference")
    a, b, role = _roles(pair, members, shares)
    return Recommendation(a.system_id, b.system_id, weak, role)


def _entry(code: str, device: Optional[int], peer: Optional[int], detail: str):
    return {"code": code, "device": device, "peer": peer, "detail": detail}


def _share_text(shares: Shares, rounds: int, leader: int, responder: int) -> str:
    if (leader, responder) not in shares:
        return "unverified"
    kept = round(shares[(leader, responder)] * rounds)
    return f"{kept} of {rounds} rounds"


def power_warnings(a: Member, b: Optional[Member]) -> list[dict[str, Any]]:
    """A's power source and A's and B's battery."""
    entries = []
    power = a.power
    if not power.external:
        source = "battery" if power.input == "battery" else "an unknown source"
        if power.percent is not None:
            source += f" ({power.percent:.0f} %)"
        entries.append(
            _entry(
                "time-ref-on-battery",
                a.system_id,
                None,
                f"A, the time reference, runs on {source}: the whole cell stops "
                "if it stops",
            )
        )
    elif power.voltage is None:
        entries.append(
            _entry(
                "time-ref-no-pack",
                a.system_id,
                None,
                "A, the time reference, is on external power and reports no "
                "battery voltage: a pulled cable may stop the cell",
            )
        )
    for role, member in (("A", a), ("B", b)):
        if member is not None and (member.power.low or member.power.warning):
            level = (
                "low battery" if member.power.low else "battery below its warning level"
            )
            entries.append(
                _entry("initiator-battery", member.system_id, None, f"{role}: {level}")
            )
    return entries


def warnings(
    members: Sequence[Member],
    shares: Shares,
    rounds: int,
    a: Member,
    b: Optional[Member],
    *,
    weak: bool = False,
    free_heard: bool = False,
) -> list[dict[str, Any]]:
    """The warnings on the initiators ``a`` and ``b`` (None: one initiator)
    of a surveyed group, as survey gate entries. ``weak``: the recommendation
    they come from passed no candidate filter; ``free_heard``: a pair without
    A passed it. None blocks a commit."""
    entries = power_warnings(a, b)
    initiators = [(role, m) for role, m in (("A", a), ("B", b)) if m is not None]
    ids = {m.system_id for _, m in initiators}
    for other in members:
        if other.system_id in ids:
            continue
        for role, leader in initiators:
            if not _heard(shares, leader.system_id, other.system_id):
                heard = _share_text(shares, rounds, leader.system_id, other.system_id)
                entries.append(
                    _entry(
                        "initiator-not-heard",
                        other.system_id,
                        leader.system_id,
                        f"hears {role} in {heard}",
                    )
                )
        if not any(_heard(shares, m.system_id, other.system_id) for _, m in initiators):
            entries.append(
                _entry(
                    "anchor-unreached",
                    other.system_id,
                    None,
                    "hears no initiator well: no tag can use it in their rounds",
                )
            )
    if b is None:
        entries.append(
            _entry(
                "single-initiator",
                a.system_id,
                None,
                "one initiator: a drone that loses its poll loses the fix",
            )
        )
    else:
        for leader, responder, role in ((a, b, "A"), (b, a, "B")):
            if not _heard(shares, leader.system_id, responder.system_id):
                heard = _share_text(
                    shares, rounds, leader.system_id, responder.system_id
                )
                entries.append(
                    _entry(
                        "initiators-weak-link",
                        responder.system_id,
                        leader.system_id,
                        f"hears {role} in {heard}: B stops leading when it loses A"
                        if role == "A"
                        else f"hears {role} in {heard}",
                    )
                )
        diameter = max(
            (_distance(m, n) for m, n in combinations(members, 2)), default=0.0
        )
        if (
            _distance(a, b) < CLOSE_SHARE * diameter
            or _plan_distance(a, b) < SAME_STAND_M
        ):
            entries.append(
                _entry(
                    "initiators-close",
                    a.system_id,
                    b.system_id,
                    f"{_distance(a, b):.1f} m apart: one obstacle or one antenna "
                    "null hides both",
                )
            )
    if weak:
        pairs = "no pair with A" if free_heard else "no pair of anchors"
        entries.append(
            _entry(
                "recommendation-weak",
                None,
                None,
                f"{pairs} is heard well by every other anchor; check the links listed",
            )
        )
    return entries


@dataclass(frozen=True)
class Choice:
    """The initiators of a fitted survey: the rule's pick and B as the
    operator chose it. A is the group's A0 (``time_reference``), and there
    is no pick without it; ``supported`` says whether the anchors can take
    a B."""

    members: tuple[Member, ...]
    shares: Mapping[tuple[int, int], float]
    rounds: int
    time_reference: Optional[int]
    supported: bool
    recommended: Optional[Recommendation]
    #: the rule's pick with A free, when its A is not A0
    free: Optional[Recommendation]
    b: Optional[int]
    #: B differs from the recommendation
    overridden: bool = False
    #: the operator chose B against the recommendation of the time: a new
    #: fit keeps it
    selected: bool = False

    @property
    def a(self) -> Optional[int]:
        return self.time_reference

    def with_b(self, b: Optional[int], *, selected: Optional[bool] = None) -> Choice:
        """B as chosen; choosing the recommended one returns to the
        recommendation unless ``selected`` says otherwise."""
        recommended = None if self.recommended is None else self.recommended.b
        overridden = b != recommended
        if selected is None:
            selected = overridden
        return replace(self, b=b, overridden=overridden, selected=selected)

    def _member(self, system_id: Optional[int]) -> Optional[Member]:
        return next((m for m in self.members if m.system_id == system_id), None)

    @property
    def warnings(self) -> list[dict[str, Any]]:
        a = self._member(self.a)
        if a is None:
            return []
        weak = self.recommended is not None and self.recommended.weak
        free = self.free
        entries = warnings(
            self.members,
            self.shares,
            self.rounds,
            a,
            self._member(self.b),
            weak=weak,
            free_heard=free is not None and not free.weak,
        )
        free_a = None if free is None else self._member(free.a)
        # only power is worth a new table: the other criteria only break ties
        # between anchors that serve as A equally well
        if (
            free_a is not None
            and free_a is not a
            and free_a.power.external
            and not a.power.external
        ):
            entries.append(
                _entry(
                    "time-ref-not-a0",
                    free_a.system_id,
                    a.system_id,
                    "the first is on external power and A0, the second, is not: "
                    "it would be the better time reference. Re-provision the "
                    "anchor table to change it, then survey again; this commit "
                    "applies B only",
                )
            )
        return entries

    @property
    def json(self) -> dict[str, Any]:
        return {
            "supported": self.supported,
            "a": self.a,
            "b": self.b,
            "overridden": self.overridden,
            "recommended": None if self.recommended is None else self.recommended.json,
            "warnings": self.warnings,
        }


def choose(
    members: Sequence[Member],
    shares: Mapping[tuple[int, int], float],
    rounds: int,
    *,
    time_reference: Optional[int],
    supported: bool,
) -> Choice:
    """The rule's pick for the group, held to A = ``time_reference`` (the
    group's A0, None when it is not in the group: then there is none), with
    B as recommended; without ``supported`` B starts unset."""
    free = recommend(members, shares)
    recommended = None
    if time_reference is not None and free is not None:
        recommended = recommend(members, shares, time_reference=time_reference)
    b = recommended.b if recommended is not None and supported else None
    return Choice(
        members=tuple(members),
        shares=dict(shares),
        rounds=rounds,
        time_reference=time_reference,
        supported=supported,
        recommended=recommended,
        free=(
            free
            if recommended is not None and free is not None and free.a != recommended.a
            else None
        ),
        b=b,
    )
