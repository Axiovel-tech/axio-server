"""The further initiators of a survey commit (X-RTLS-SURVEY ``commit`` with
``initiators``, rtls/survey_initiators.py): what is refused before a write,
the writes of each anchor, and an anchor that misses them."""

import math
from itertools import permutations, product

import pytest
from rtls_support import set_fake_param
from rtlslink.dialect import load_dialect
from rtlslink.protocol import PARAM_ACK_FAILED
from survey_support import FLAT, commit, fly_drone, measure, request, survey_cell

from flockwave.server.ext.rtls.survey_initiators import LEADER_PARAMS, leader_writes
from flockwave.server.message_hub import MessageHub
from flockwave.server.model.builders import FlockwaveMessageBuilder

IDS = list(FLAT)
REFERENCES = ("UWB_REF2_MM", "UWB_REF3_MM", "UWB_REF4_MM")
INCOMPLETE = ("incomplete", "Not every anchor took the survey")

#: every list of leaders an anchor accepts, of four responders
LISTS = [
    (*leaders, *(0,) * (3 - len(leaders)))
    for count in range(4)
    for leaders in permutations((2, 3, 4, 5), count)
]


@pytest.fixture(scope="module")
def dialect():
    return load_dialect()


@pytest.fixture
def hub():
    return MessageHub()


@pytest.fixture
def builder():
    return FlockwaveMessageBuilder()


@pytest.fixture
async def cell(dialect, nursery, autojump_clock, builder, hub):
    """A measured cell whose anchors run one initiator in a block that holds
    four rounds."""
    cell = await survey_cell(dialect, nursery)
    await _provision(cell)
    await measure(cell, builder, hub)
    return cell


async def _provision(cell, ids=IDS, leaders=(0, 0, 0), block_ms=48):
    for system_id in ids:
        device = cell.devices[system_id]
        for name, mac in zip(LEADER_PARAMS, leaders, strict=True):
            set_fake_param(device, name, mac, "uint16")
        for name in REFERENCES:
            set_fake_param(device, name, 1234, "uint32")
        set_fake_param(device, "UWB_BLOCK_MS", block_ms, "uint16")
        await cell.ext.get_param_list(system_id)


def _stored(cell, system_id, names):
    params = cell.devices[system_id].params
    return tuple(int.from_bytes(params[name][0], "little") for name in names)


def _leaders(cell):
    return {system_id: _stored(cell, system_id, LEADER_PARAMS) for system_id in IDS}


def _range_mm(a, b):
    return 0 if a == b else round(math.dist(FLAT[a], FLAT[b]) * 1000)


def test_every_write_leaves_a_list_the_anchor_accepts():
    for stored, target in product(LISTS, LISTS):
        now = list(stored)
        for name, mac in leader_writes(stored, target):
            now[LEADER_PARAMS.index(name)] = mac
            assert tuple(now) in LISTS, (stored, target)
        assert tuple(now) == target


def test_an_anchor_that_has_the_list_is_not_written():
    assert not any(list(leader_writes(leaders, leaders)) for leaders in LISTS)


async def test_a_commit_gives_every_anchor_the_initiators_and_references(
    cell, builder, hub
):
    answer = await commit(cell, builder, hub, initiators=[203, 202])

    assert (answer["result"], answer["reason"]) == ("committed", None)
    assert _leaders(cell) == dict.fromkeys(IDS, (3, 2, 0))
    for system_id in IDS:
        assert _stored(cell, system_id, REFERENCES) == (
            _range_mm(203, system_id),
            _range_mm(202, system_id),
            0,
        )
    survey = answer["survey"]["commit"]
    assert (survey["initiators"], survey["leftOut"]) == ([203, 202], [])


async def test_an_empty_list_leaves_one_initiator(cell, builder, hub):
    await _provision(cell, leaders=(2, 3, 4))

    answer = await commit(cell, builder, hub, initiators=[])

    assert answer["result"] == "committed"
    assert _leaders(cell) == dict.fromkeys(IDS, (0, 0, 0))
    assert _stored(cell, 201, REFERENCES) == (0, 0, 0)
    assert answer["survey"]["commit"]["initiators"] == []


async def test_without_a_list_the_stored_initiators_stay(cell, builder, hub):
    await _provision(cell, leaders=(4, 0, 0))

    answer = await commit(cell, builder, hub)

    assert answer["result"] == "committed"
    assert _leaders(cell) == dict.fromkeys(IDS, (4, 0, 0))
    assert _stored(cell, 201, REFERENCES) == (_range_mm(204, 201), 0, 0)
    assert "initiators" not in answer["survey"]["commit"]


async def test_the_same_commit_brings_in_an_anchor_that_did_not_answer(
    cell, builder, hub
):
    cell.devices[204].respond_to_set = False
    answer = await commit(cell, builder, hub, initiators=[202, 203])

    assert (answer["result"], answer["reason"]) == INCOMPLETE
    assert answer["survey"]["commit"]["results"]["204"] == {
        "written": "failed",
        "detail": "RTLS anchor A3: no answer",
    }
    assert _leaders(cell)[204] == (0, 0, 0)
    # it does not get the position either: tags leave it out
    assert cell.stored(204) is None

    cell.devices[204].respond_to_set = True
    answer = await commit(cell, builder, hub, initiators=[202, 203])

    assert (answer["result"], answer["reason"]) == ("committed", None)
    assert answer["survey"]["commit"]["surveyId"] == 1
    assert _leaders(cell) == dict.fromkeys(IDS, (2, 3, 0))


async def test_a_retry_without_the_list_still_writes_the_held_one(cell, builder, hub):
    cell.devices[204].respond_to_set = False
    await commit(cell, builder, hub, initiators=[202])
    cell.devices[204].respond_to_set = True

    answer = await commit(cell, builder, hub)

    assert answer["result"] == "committed"
    assert answer["survey"]["commit"]["initiators"] == [202]
    assert _leaders(cell) == dict.fromkeys(IDS, (2, 0, 0))


async def test_other_initiators_after_a_missed_commit_make_a_new_one(
    cell, builder, hub
):
    cell.devices[204].respond_to_set = False
    await commit(cell, builder, hub, initiators=[202, 203])
    cell.devices[204].respond_to_set = True

    answer = await commit(cell, builder, hub, initiators=[203])

    assert answer["result"] == "committed"
    assert answer["survey"]["commit"]["surveyId"] == 2
    assert _leaders(cell) == dict.fromkeys(IDS, (3, 0, 0))


async def test_an_anchor_that_refuses_an_initiator_is_reported(cell, builder, hub):
    cell.devices[202].set_result = PARAM_ACK_FAILED

    answer = await commit(cell, builder, hub, initiators=[203])

    assert (answer["result"], answer["reason"]) == INCOMPLETE
    assert answer["survey"]["commit"]["results"]["202"] == {
        "written": "failed",
        "detail": "RTLS anchor A1 refused its initiators",
    }


async def test_a_list_written_past_the_server_is_seen(cell, builder, hub):
    # the server read one initiator; another tool has since written two
    set_fake_param(cell.devices[203], "UWB_INIT2_MAC", 4, "uint16")
    set_fake_param(cell.devices[203], "UWB_INIT3_MAC", 2, "uint16")

    answer = await commit(cell, builder, hub, initiators=[])

    assert answer["result"] == "committed"
    assert _leaders(cell) == dict.fromkeys(IDS, (0, 0, 0))


async def test_an_anchor_of_the_table_that_is_left_out_is_named(
    dialect, nursery, autojump_clock, builder, hub
):
    cell = await survey_cell(dialect, nursery)
    await _provision(cell)
    set_fake_param(cell.devices[201], "UWB_AN_COUNT", 5, "uint8")
    set_fake_param(cell.devices[201], "UWB_AN4_MAC", 9, "uint16")
    await cell.ext.get_param_list(201)
    await cell.asleep(204)
    group = IDS[:3]
    await measure(cell, builder, hub, anchors=group)

    answer = await commit(cell, builder, hub, reporting=group, initiators=[202])

    assert answer["result"] == "committed"
    assert answer["survey"]["commit"]["leftOut"] == [
        {"mac": 4, "device": 204},
        {"mac": 9, "device": None},
    ]
    assert _leaders(cell)[204] == (0, 0, 0)


def _short_block(cell):
    set_fake_param(cell.devices[203], "UWB_BLOCK_MS", 24, "uint16")


def _other_table(cell):
    set_fake_param(cell.devices[203], "UWB_AN1_MAC", 77, "uint16")
    raw, _ = cell.devices[203].params["UWB_AN1_MAC"]
    cell.ext._protocol.devices[203].params["UWB_AN1_MAC"] = raw


def _silent(cell):
    cell.devices[203].drop_from_list.add("UWB_INIT2_MAC")
    del cell.devices[203].params["UWB_INIT2_MAC"]


def _old_firmware(cell):
    known = cell.ext._protocol.devices[203]
    for name in ("UWB_INIT3_MAC", "UWB_INIT4_MAC"):
        del cell.devices[203].params[name]
        del known.params[name]
        known.param_count -= 1


@pytest.mark.parametrize(
    "change, initiators, reason",
    [
        (None, [209], "Initiator 209 is not in the survey"),
        (
            None,
            [202, 201],
            "RTLS anchor A0 is the time reference, always the first initiator",
        ),
        (
            _short_block,
            [202, 204],
            "RTLS anchor A2: 3 initiators need a block of 36 ms, not 24; set "
            "UWB_BLOCK_MS on every tag and anchor first",
        ),
        (
            _other_table,
            [202],
            "RTLS anchor A2: RTLS anchor A1 is not one responder of its table",
        ),
        (_silent, [202], "RTLS anchor A2: its initiators could not be read"),
        (
            _old_firmware,
            [202, 204],
            "RTLS anchor A2: its firmware has too few initiators",
        ),
        (lambda cell: fly_drone(cell.ext, armed=True), [202], "Drone 17 is armed"),
    ],
)
async def test_what_an_anchor_would_not_take_is_refused_before_a_write(
    cell, builder, hub, change, initiators, reason
):
    if change:
        change(cell)

    answer = await commit(cell, builder, hub, reporting=(), initiators=initiators)

    assert (answer["result"], answer["reason"]) == ("refused", reason)
    assert answer["survey"]["state"] == "ready"
    assert cell.locations == []
    assert _stored(cell, 201, LEADER_PARAMS) == (0, 0, 0)


async def test_a_reference_that_was_never_read_refuses_the_commit(cell, builder, hub):
    # the server's list of 203 lacks it and the read before the commit is lost
    device = cell.devices[203]
    del cell.ext._protocol.devices[203].params["UWB_REF2_MM"]
    handle = device.handle

    def lossy(data):
        device.read_requests.clear()
        replies = handle(data)
        return [] if "UWB_REF2_MM" in device.read_requests else replies

    device.handle = lossy
    answer = await commit(cell, builder, hub, reporting=(), initiators=[202])

    assert (answer["result"], answer["reason"]) == (
        "refused",
        "RTLS anchor A2: its range references could not be read",
    )
    assert _leaders(cell) == dict.fromkeys(IDS, (0, 0, 0))
    assert cell.locations == []

    device.handle = handle
    answer = await commit(cell, builder, hub, initiators=[202])

    assert answer["result"] == "committed"
    assert _stored(cell, 203, REFERENCES) == (_range_mm(202, 203), 0, 0)


async def test_firmware_without_references_still_gets_the_initiators(
    cell, builder, hub
):
    known = cell.ext._protocol.devices[203]
    for name in REFERENCES:
        del cell.devices[203].params[name]
        del known.params[name]
        known.param_count -= 1

    answer = await commit(cell, builder, hub, initiators=[202])

    assert answer["result"] == "committed"
    assert _leaders(cell)[203] == (2, 0, 0)


async def test_locked_anchors_refuse_initiators(cell, builder, hub):
    await cell.report([203], lock=1.0)
    answer = await commit(cell, builder, hub, reporting=(), initiators=[202])
    assert (answer["result"], answer["reason"]) == (
        "refused",
        "Unlock the anchors first",
    )


async def test_initiators_need_the_time_reference_in_the_survey(
    dialect, nursery, autojump_clock, builder, hub
):
    cell = await survey_cell(dialect, nursery)
    await _provision(cell)
    await cell.asleep(201)
    await measure(cell, builder, hub, anchors=IDS[1:])

    answer = await commit(cell, builder, hub, reporting=(), initiators=[203])

    assert (answer["result"], answer["reason"]) == (
        "refused",
        "The time reference is not in the survey: it keeps its initiators",
    )


@pytest.mark.parametrize(
    "initiators", ["202", [202, 202], [202, 203, 204, 205], [True], [0], {"b": 202}]
)
async def test_a_malformed_list_is_a_nak(cell, builder, hub, initiators):
    response = await request(cell, builder, hub, "commit", initiators=initiators)
    assert response["type"] == "ACK-NAK"
    assert cell.locations == []
