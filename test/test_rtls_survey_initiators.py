"""The initiators a survey recommends and the warnings on a choice
(rtls/survey_initiators.py): pure, from positions, inlier shares and power."""

import random
from itertools import permutations

import pytest

from flockwave.server.ext.rtls.survey_fit import DirectedRange
from flockwave.server.ext.rtls.survey_initiators import (
    Member,
    Power,
    choose,
    inlier_shares,
    recommend,
    warnings,
)

ROUNDS = 1000

#: the bench cell of 2026-11-30, system ID -> north, east, down (fitted): Macs
#: 1-4 on the floor, 5-8 on top of the same stands, 3.9 m up
BENCH = {
    101: (0.0, 0.0, -0.004),
    102: (8.713, 0.0, -0.002),
    103: (0.121, 9.269, 0.005),
    104: (8.669, 9.17, 0.001),
    105: (0.059, 0.09, -3.928),
    106: (8.624, -0.005, -3.919),
    107: (0.185, 9.217, -3.925),
    108: (8.591, 9.174, -3.932),
}

#: that rotation's inliers below 1000 of 1000, (leader, responder) by MAC
BENCH_INLIERS = {
    (2, 4): 799,
    (2, 8): 998,
    (2, 6): 999,
    (3, 1): 996,
    (3, 7): 999,
    (4, 3): 996,
    (4, 2): 849,
    (4, 7): 999,
    (5, 1): 999,
    (6, 8): 972,
    (7, 3): 999,
    (8, 6): 990,
    (8, 2): 999,
}

EXTERNAL = Power(input="poe", voltage=4.1)
BATTERY = Power(input="battery", percent=82.0, voltage=3.9)


def _members(positions, power=None):
    power = power or {}
    return [
        Member(system_id, index + 1, position, power.get(system_id, Power()))
        for index, (system_id, position) in enumerate(positions.items())
    ]


def _shares(positions, inliers=None, missing=()):
    """Every direction heard in every round, but ``inliers`` (by MAC) and
    the ``missing`` directions (system IDs)."""
    ids = list(positions)
    shares = {}
    for leader in ids:
        for responder in ids:
            if leader == responder or (leader, responder) in missing:
                continue
            mac = (ids.index(leader) + 1, ids.index(responder) + 1)
            shares[leader, responder] = (inliers or {}).get(mac, ROUNDS) / ROUNDS
    return shares


def _bench(power=None, **kwargs):
    return _members(BENCH, power), _shares(BENCH, BENCH_INLIERS, **kwargs)


def _pick(members, shares, **kwargs):
    found = recommend(members, shares, **kwargs)
    return found.a, found.b


def _codes(entries):
    return [(entry["code"], entry["device"], entry["peer"]) for entry in entries]


def test_the_bench_cell_gives_mac_1_and_mac_8():
    members, shares = _bench()
    found = recommend(members, shares)
    assert (found.a, found.b, found.weak) == (101, 108, False)
    # neither is on external power and both are heard as well: the low one
    # leads, being the better heard of the two
    assert found.role == "heard"


def test_an_anchor_on_external_power_is_a():
    members, shares = _bench(power={108: EXTERNAL})
    found = recommend(members, shares)
    assert (found.a, found.b, found.role) == (108, 101, "power")


def test_power_decides_which_end_is_a_never_the_pair():
    # Mac 2 on PoE: the pair stays 1+8, power only breaks ties within it
    members, shares = _bench(power={102: EXTERNAL})
    assert _pick(members, shares) == (101, 108)


def test_the_inlier_share_is_of_the_commanded_rounds():
    measured = {
        (101, 102): DirectedRange(5.0, 0.01, 799, 1.0),
        (102, 101): DirectedRange(5.0, 0.01, 1000, 1.0),
    }
    assert inlier_shares(measured, ROUNDS) == {(101, 102): 0.799, (102, 101): 1.0}


def test_the_pick_does_not_change_with_three_centimetres_of_survey_noise():
    rng = random.Random(1201)
    _, shares = _bench()
    for _ in range(200):
        noisy = {
            system_id: tuple(c + rng.gauss(0.0, 0.03) for c in position)
            for system_id, position in BENCH.items()
        }
        assert _pick(_members(noisy), shares) == (101, 108)


def test_the_pick_does_not_depend_on_the_order_of_the_anchors():
    members, shares = _bench()
    for order in list(permutations(members))[::997]:
        assert _pick(list(order), shares) == (101, 108)


def test_a_weak_link_moves_the_pick_and_an_override_warns_of_it():
    # Mac 8 hears Mac 1 in 70 % of the rounds: 1+8 is no candidate
    members, shares = _bench()
    shares[101, 108] = 0.7
    found = recommend(members, shares)
    assert (found.a, found.b, found.weak) == (103, 106, False)

    by_id = {m.system_id: m for m in members}
    entries = warnings(members, shares, ROUNDS, by_id[101], by_id[108])
    assert ("initiators-weak-link", 108, 101) in _codes(entries)
    weak = next(e for e in entries if e["code"] == "initiators-weak-link")
    assert weak["detail"].startswith("hears A in 700 of 1000 rounds")


def test_an_unverified_direction_is_no_candidate_and_reads_unverified():
    members, shares = _bench(missing={(108, 102)})
    assert _pick(members, shares) == (103, 106)

    by_id = {m.system_id: m for m in members}
    entries = warnings(members, shares, ROUNDS, by_id[101], by_id[108])
    assert [e["detail"] for e in entries if e["code"] == "initiator-not-heard"] == [
        "hears B in unverified"
    ]


def test_no_candidate_keeps_the_best_pair_and_labels_it_weak():
    # Mac 3 hears nobody well: no pair is heard well by every other anchor.
    # The pair with the fewest weak links leads from Mac 3 itself
    members, shares = _bench()
    for leader in BENCH:
        if leader != 103:
            shares[leader, 103] = 0.5
    found = recommend(members, shares)
    assert (found.a, found.b, found.weak) == (103, 106, True)
    by_id = {m.system_id: m for m in members}
    entries = warnings(
        members, shares, ROUNDS, by_id[found.a], by_id[found.b], weak=True
    )
    assert ("initiators-weak-link", 103, 106) in _codes(entries)
    assert ("recommendation-weak", None, None) in _codes(entries)

    # an override that leaves Mac 3 a responder leaves it unreached
    entries = warnings(members, shares, ROUNDS, by_id[101], by_id[108])
    assert ("anchor-unreached", 103, None) in _codes(entries)


def test_two_anchors_of_one_stand_are_close():
    members, shares = _bench()
    by_id = {m.system_id: m for m in members}
    entries = warnings(members, shares, ROUNDS, by_id[101], by_id[105])
    assert ("initiators-close", 101, 105) in _codes(entries)
    assert "initiators-close" not in [
        e["code"] for e in warnings(members, shares, ROUNDS, by_id[101], by_id[108])
    ]


def test_one_initiator_warns_and_names_every_anchor_that_hears_it_poorly():
    members, shares = _bench()
    by_id = {m.system_id: m for m in members}
    entries = warnings(members, shares, ROUNDS, by_id[102], None)
    assert ("single-initiator", 102, None) in _codes(entries)
    assert ("initiator-not-heard", 104, 102) in _codes(entries)
    assert ("anchor-unreached", 104, None) in _codes(entries)


@pytest.mark.parametrize(
    "power, expected",
    [
        (Power(), [("time-ref-on-battery", 101, None)]),
        (BATTERY, [("time-ref-on-battery", 101, None)]),
        (Power(input="usb"), [("time-ref-no-pack", 101, None)]),
        (EXTERNAL, []),
        (
            Power(input="battery", warning=True, voltage=3.5),
            [("time-ref-on-battery", 101, None), ("initiator-battery", 101, None)],
        ),
    ],
)
def test_the_time_references_power(power, expected):
    members, shares = _bench(power={101: power})
    by_id = {m.system_id: m for m in members}
    entries = warnings(members, shares, ROUNDS, by_id[101], by_id[108])
    power_codes = ("time-ref-on-battery", "time-ref-no-pack", "initiator-battery")
    assert [c for c in _codes(entries) if c[0] in power_codes] == expected


def test_no_pack_says_what_a_reports():
    members, shares = _bench(power={101: Power(input="usb")})
    by_id = {m.system_id: m for m in members}
    entry = warnings(members, shares, ROUNDS, by_id[101], by_id[108])[0]
    assert "reports no battery voltage" in entry["detail"]


def test_the_battery_text_carries_the_charge():
    members, shares = _bench(power={101: BATTERY})
    by_id = {m.system_id: m for m in members}
    entry = warnings(members, shares, ROUNDS, by_id[101], by_id[108])[0]
    assert entry["detail"] == (
        "A, the time reference, runs on battery (82 %): the whole cell stops "
        "if it stops"
    )


def test_b_on_a_low_battery_warns():
    members, shares = _bench(
        power={101: EXTERNAL, 108: Power(input="battery", low=True)}
    )
    by_id = {m.system_id: m for m in members}
    entries = warnings(members, shares, ROUNDS, by_id[101], by_id[108])
    assert _codes(entries) == [("initiator-battery", 108, None)]
    assert entries[0]["detail"] == "B: low battery"


def test_a_is_held_to_a0_and_the_free_pick_is_named():
    members, shares = _bench(power={108: EXTERNAL})
    choice = choose(members, shares, ROUNDS, time_reference=101, supported=True)
    assert (choice.a, choice.b, choice.overridden) == (101, 108, False)
    assert choice.recommended.role == "time-reference"
    advice = [e for e in choice.warnings if e["code"] == "time-ref-not-a0"]
    assert _codes(advice) == [("time-ref-not-a0", 108, 101)]
    assert "on external power" in advice[0]["detail"]


def test_no_advice_when_a0_is_on_external_power_too():
    # the bench on 12-02: A0 on PoE, Mac 8 on USB and heard a little better
    members, shares = _bench(
        power={101: EXTERNAL, 108: Power(input="usb", voltage=4.1)}
    )
    shares = {**shares, **{(108, r): 1.0 for r in (102, 103, 104, 105, 106, 107)}}
    shares[(101, 104)] = 0.95
    choice = choose(members, shares, ROUNDS, time_reference=101, supported=True)
    assert (choice.a, choice.b) == (101, 108)
    assert choice.free is not None and choice.free.role == "heard"
    assert "time-ref-not-a0" not in [e["code"] for e in choice.warnings]


def test_a0_outside_the_free_pick_gets_the_best_partner():
    members, shares = _bench()
    choice = choose(members, shares, ROUNDS, time_reference=103, supported=True)
    assert (choice.a, choice.b) == (103, 106)
    assert choice.free.a == 101


def test_a_free_pick_on_a0_is_still_the_time_reference():
    members, shares = _bench()
    choice = choose(members, shares, ROUNDS, time_reference=101, supported=True)
    assert choice.recommended.role == "time-reference"
    assert choice.free is None
    assert "time-ref-not-a0" not in [e["code"] for e in choice.warnings]


def test_a0_on_battery_hears_of_a_free_pair_both_on_external_power():
    # 1+8 is no candidate; the free pick, 3+6, has both on PoE, so power
    # does not decide its roles
    members, shares = _bench(power={101: BATTERY, 103: EXTERNAL, 106: EXTERNAL})
    shares[101, 108] = 0.7
    choice = choose(members, shares, ROUNDS, time_reference=101, supported=True)
    assert choice.free.role != "power"
    advice = [e for e in choice.warnings if e["code"] == "time-ref-not-a0"]
    assert _codes(advice) == [("time-ref-not-a0", choice.free.a, 101)]


def test_a_weak_pick_says_when_only_the_pairs_with_a0_fail():
    members, shares = _bench()
    for responder in BENCH:
        if responder != 101:
            shares[101, responder] = 0.5
    choice = choose(members, shares, ROUNDS, time_reference=101, supported=True)
    assert choice.recommended.weak and not choice.free.weak
    weak = next(e for e in choice.warnings if e["code"] == "recommendation-weak")
    assert weak["detail"].startswith("no pair with A is heard well")


def test_without_a0_in_the_group_there_is_no_pick():
    members, shares = _bench()
    choice = choose(members, shares, ROUNDS, time_reference=None, supported=False)
    assert (choice.a, choice.b, choice.json["recommended"]) == (None, None, None)
    assert choice.warnings == []


def test_an_override_is_marked_and_warned_on():
    members, shares = _bench(power={101: EXTERNAL})
    choice = choose(members, shares, ROUNDS, time_reference=101, supported=True)
    assert choice.warnings == []
    assert choice.json["recommended"] == {
        "a": 101,
        "b": 108,
        "weak": False,
        "role": "time-reference",
    }

    single = choice.with_b(None)
    assert single.overridden
    assert _codes(single.warnings) == [("single-initiator", 101, None)]
    assert not single.with_b(108).overridden


def test_without_firmware_support_b_starts_unset():
    members, shares = _bench()
    choice = choose(members, shares, ROUNDS, time_reference=101, supported=False)
    assert (choice.b, choice.overridden, choice.json["supported"]) == (
        None,
        False,
        False,
    )
    assert choice.recommended.b == 108


def _layout(points):
    """``(x, y, up)`` points as members, system IDs from 1."""
    positions = {i + 1: (x, y, -z) for i, (x, y, z) in enumerate(points)}
    return _members(positions), _shares(positions)


def _stacked(x1, y1, low, high):
    corners = [(0, 0), (x1, 0), (0, y1), (x1, y1)]
    return [(x, y, low) for x, y in corners] + [(x, y, high) for x, y in corners]


#: the layouts of the rule study's desk check (rule-fable/desk_check.py)
#: with every link heard, and the pair it found
@pytest.mark.parametrize(
    "points, expected",
    [
        (_stacked(5, 5, 0.5, 2.5), (1, 8)),
        (_stacked(15, 15, 1, 5), (1, 8)),
        (_stacked(30, 15, 1, 5), (1, 8)),
        ([(0, 0, 2), (10, 0, 2), (0, 10, 2), (10, 10, 2)], (1, 4)),
        ([(0, 0, 1), (12, 0, 1), (0, 8, 1), (12, 8, 1), (0, 0, 4)], (1, 4)),
        (
            [
                (0, 0, 2.5),
                (12, 0, 2.5),
                (14, 7, 2.5),
                (5, 10, 2.5),
                (0, 6, 5),
                (12, 4, 5),
            ],
            (5, 6),
        ),
        (
            [(0, 0, 1), (10, 0, 1), (20, 0, 1), (0, 0, 5), (10, 0, 5), (20, 0, 5)]
            + [(4, 12, 3), (16, 12, 3)],
            (2, 7),
        ),
        (
            [(0, 0, 1), (30, 0, 1), (0, 15, 1), (30, 15, 1)]
            + [(15, 0, 5), (15, 15, 5), (0, 7.5, 5), (30, 7.5, 5)],
            (1, 4),
        ),
    ],
)
def test_the_desk_check_layouts(points, expected):
    assert _pick(*_layout(points)) == expected


def test_three_anchors_give_a_pair():
    members, shares = _layout([(0, 0, 1), (6, 0, 1), (0, 5, 2.5)])
    assert recommend(members, shares) is not None
