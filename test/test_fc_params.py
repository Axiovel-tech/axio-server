import json
from contextlib import asynccontextmanager
from functools import partial

import pytest
import trio
import trio.testing
from flockwave.channels import ParserChannel
from flockwave.encoders.json import create_json_encoder
from flockwave.parsers.json import create_json_parser

from flockwave.server.ext.mavlink.fc_params import cli
from flockwave.server.ext.mavlink.fc_params.core import (
    NAV_TUNING,
    Snapshot,
    apply,
    apply_drone,
    desired_from_json,
    float32,
    mark_deadline,
    plan,
    read,
)
from flockwave.server.ext.mavlink.flockwave_client import FlockwaveClient
from flockwave.server.ext.mavlink.log_collection.cli import receipts_from
from flockwave.server.ext.rtls.verify import IN_DEPTH_PARAMS


@pytest.fixture
def autojump_clock():
    return trio.testing.MockClock(autojump_threshold=0)


class FakeFleet:
    """Flight controllers as the server's PRM-GET / PRM-SET present them."""

    def __init__(self, params: dict[str, dict[str, float]]):
        self.params = params
        self.integers: set[str] = set()
        self.writes: list[tuple[str, str, float]] = []
        self.reads: list[tuple[str, str]] = []
        self.blind_after_write: set[str] = set()
        self.write_errors: dict[tuple[str, str], str] = {}
        self.hang_writes: set[str] = set()
        self.armed: dict[str, bool] = {}

    async def read(self, uavs, name):
        values, errors = {}, {}
        for uav in uavs:
            self.reads.append((uav, name))
            fc = self.params.get(uav)
            if fc is None:
                errors[uav] = "No such UAV"
            elif uav in self.blind_after_write and any(
                w[0] == uav for w in self.writes
            ):
                errors[uav] = "server stopped reporting progress"
            elif name not in fc:
                errors[uav] = f"No such parameter: {name}"
            else:
                values[uav] = fc[name]
        return values, errors

    async def write(self, uav, name, value):
        self.writes.append((uav, name, value))
        if uav in self.hang_writes:
            await trio.sleep_forever()
        error = self.write_errors.get((uav, name))
        if error is None:
            stored = int(value) if name in self.integers else value
            self.params[uav][name] = float32(stored)
        return error

    @asynccontextmanager
    async def open(self):
        yield self


def fleet_with(**uavs):
    return FakeFleet(
        {uav: {k: float32(v) for k, v in p.items()} for uav, p in uavs.items()}
    )


# ---- values and plan --------------------------------------------------------


def test_values_file_keeps_its_order_as_the_write_order():
    data = json.loads('{"RC9_OPTION": 153, "FLTMODE1": 0, "WPNAV_SPEED": 250.5}')
    assert list(desired_from_json(data)) == ["RC9_OPTION", "FLTMODE1", "WPNAV_SPEED"]


@pytest.mark.parametrize(
    "data, message",
    [
        ({"FLTMODE1": "6"}, "not a number"),
        ({"FLTMODE1": True}, "not a number"),
        ({"FLTMODE1": float("nan")}, "not finite"),
        ({"FLTMODE1": 1e39}, "32-bit float"),
        ({"SHOW_ORIGIN_LAT": 415033321}, "not exact"),
        ({"FLTMODE-1": 1}, "not an ArduPilot parameter name"),
        ({"fltmode1": 1, "FLTMODE1": 2}, "appears twice"),
        ({"A_NAME_LONGER_THAN_16": 1}, "not an ArduPilot parameter name"),
        ({}, "non-empty"),
        ([1, 2], "non-empty"),
    ],
)
def test_values_file_rejects_what_the_float_wire_cannot_carry(data, message):
    with pytest.raises(ValueError, match=message):
        desired_from_json(data)


def test_a_later_invalid_value_stops_the_run_before_anything_is_read(tmp_path):
    values = tmp_path / "values.json"
    values.write_text('{"FLTMODE1": 6, "FLTMODE2": null}')
    args = cli.parse_args(["apply", "--uav", "03", "--values", str(values)])
    with pytest.raises(ValueError, match="FLTMODE2"):
        cli.prepare(args)
    assert cli.main(["apply", "--uav", "03", "--values", str(values)]) == 2


def test_plan_skips_values_equal_on_the_wire():
    snapshot = Snapshot(values={"03": {"PSC_VELXY_P": float32(0.15), "FLTMODE1": 0.0}})
    (drone,) = plan(["03"], {"PSC_VELXY_P": 0.15, "FLTMODE1": 6}, snapshot)
    assert [c.name for c in drone.changes] == ["FLTMODE1"]
    assert drone.status == "differs"


def test_an_unreadable_parameter_blocks_every_write_to_that_drone():
    snapshot = Snapshot(
        values={"03": {"FLTMODE1": 0.0}, "04": {"FLTMODE1": 0.0, "FLTMODE2": 0.0}},
        errors={"03": {"FLTMODE2": "No such parameter: FLTMODE2"}, "04": {}},
    )
    blocked, fine = plan(["03", "04"], {"FLTMODE1": 6, "FLTMODE2": 6}, snapshot)
    assert blocked.status == "blocked" and blocked.changes == []
    assert blocked.blocked == {"FLTMODE2": "No such parameter: FLTMODE2"}
    assert [c.name for c in fine.changes] == ["FLTMODE1", "FLTMODE2"]


def test_verify_compares_the_nav_tuning_profile():
    assert IN_DEPTH_PARAMS is NAV_TUNING


# ---- apply ------------------------------------------------------------------


async def test_apply_writes_only_changes_in_order_and_reads_each_back():
    fleet = fleet_with(**{"03": {"A": 1, "B": 2, "C": 3}})
    snapshot = await read(fleet, ["03"], ["C", "A", "B"], Snapshot())
    (drone,) = plan(["03"], {"C": 30, "A": 1, "B": 20}, snapshot)
    fleet.reads.clear()
    await apply(fleet.open, [drone])
    assert fleet.writes == [("03", "C", 30), ("03", "B", 20)]
    assert fleet.reads == [("03", "C"), ("03", "B")]
    assert drone.status == "applied"
    assert [(c.name, c.before, c.actual) for c in drone.changes] == [
        ("C", 3, 30),
        ("B", 2, 20),
    ]


async def test_a_value_the_drone_stores_differently_fails_and_stops_the_drone():
    fleet = fleet_with(**{"03": {"FLTMODE1": 0, "FLTMODE2": 0}})
    fleet.integers.add("FLTMODE1")
    snapshot = await read(fleet, ["03"], ["FLTMODE1", "FLTMODE2"], Snapshot())
    (drone,) = plan(["03"], {"FLTMODE1": 2.5, "FLTMODE2": 6}, snapshot)
    await apply_drone(fleet, drone)
    first, second = drone.changes
    assert (first.status, first.actual) == ("failed", 2.0)
    assert "differs" in str(first.error)
    assert second.status == "not-attempted"
    assert fleet.writes == [("03", "FLTMODE1", 2.5)]
    assert drone.status == "stopped"


async def test_a_write_error_with_the_value_landed_counts_as_applied():
    fleet = fleet_with(**{"03": {"A": 0}})
    snapshot = await read(fleet, ["03"], ["A"], Snapshot())
    (drone,) = plan(["03"], {"A": 1}, snapshot)

    async def lost_confirmation(uav, name, value):
        await FakeFleet.write(fleet, uav, name, value)
        return "server stopped reporting progress"

    fleet.write = lost_confirmation
    await apply_drone(fleet, drone)
    assert drone.changes[0].status == "applied"
    assert drone.changes[0].error is None


async def test_an_unreadable_write_is_unverified_and_stops_the_drone():
    fleet = fleet_with(**{"03": {"A": 0, "B": 0}})
    snapshot = await read(fleet, ["03"], ["A", "B"], Snapshot())
    (drone,) = plan(["03"], {"A": 1, "B": 1}, snapshot)
    fleet.blind_after_write.add("03")
    await apply_drone(fleet, drone)
    first, second = drone.changes
    assert first.status == "unverified"
    assert "read-back failed" in str(first.error)
    assert first.actual is None
    assert second.status == "not-attempted"


async def test_a_failing_drone_does_not_stop_the_others():
    fleet = fleet_with(**{"03": {"A": 0}, "04": {"A": 0}})
    fleet.blind_after_write.add("03")
    snapshot = await read(fleet, ["03", "04"], ["A"], Snapshot())
    plans = plan(["03", "04"], {"A": 1}, snapshot)
    await apply(fleet.open, plans)
    assert [d.status for d in plans] == ["stopped", "applied"]


async def test_a_lost_connection_leaves_the_change_in_flight_unverified():
    fleet = fleet_with(**{"03": {"A": 0, "B": 0}})
    snapshot = await read(fleet, ["03"], ["A", "B"], Snapshot())
    (drone,) = plan(["03"], {"A": 1, "B": 1}, snapshot)

    async def broken_read(uavs, name):
        raise trio.BrokenResourceError("server went away")

    fleet.read = broken_read
    await apply(fleet.open, [drone])
    assert drone.status == "stopped"
    assert drone.error == "server connection: server went away"
    assert [c.status for c in drone.changes] == ["unverified", "not-attempted"]
    assert "connection lost" in str(drone.changes[0].error)


def test_shortest_keeps_the_wire_value():
    from flockwave.server.ext.mavlink.fc_params.core import shortest

    assert shortest(float32(0.15)) == 0.15
    assert shortest(float32(250.5)) == 250.5
    assert float32(shortest(float32(1 / 3))) == float32(1 / 3)


async def test_deadline_keeps_partial_results(autojump_clock):
    fleet = fleet_with(**{"03": {"A": 0, "B": 0}, "04": {"A": 0, "B": 0}})
    snapshot = await read(fleet, ["03", "04"], ["A", "B"], Snapshot())
    plans = plan(["03", "04"], {"A": 1, "B": 1}, snapshot)
    fleet.hang_writes.add("03")
    with trio.move_on_after(10):
        await apply(fleet.open, plans)
    mark_deadline(plans)
    hung, done = plans
    assert [c.status for c in hung.changes] == ["unverified", "not-attempted"]
    assert "outcome unknown" in str(hung.changes[0].error)
    assert done.status == "applied"


async def test_read_deadline_keeps_the_values_already_read(autojump_clock):
    fleet = fleet_with(**{"03": {"A": 1, "B": 2}})

    async def slow_read(uavs, name):
        if name == "B":
            await trio.sleep_forever()
        return await FakeFleet.read(fleet, uavs, name)

    fleet.read = slow_read
    snapshot = Snapshot()
    with trio.move_on_after(5):
        await read(fleet, ["03"], ["A", "B"], snapshot)
    assert snapshot.values == {"03": {"A": 1.0}}
    assert snapshot.errors == {"03": {"B": "not read before the deadline"}}


# ---- shared client ----------------------------------------------------------


async def test_client_matches_early_async_messages_to_receipts():
    client_side, server_side = trio.testing.memory_stream_pair()
    client = FlockwaveClient(client_side)
    encode = create_json_encoder()
    statuses = []

    async def server():
        incoming = ParserChannel(server_side.receive_some, create_json_parser())
        request = await incoming.receive()
        for body in (
            {"type": "ASYNC-RESP", "id": "r1", "result": {"complete": True}},
            {"type": "ASYNC-ST", "id": "r2", "progress": {"object": {"phase": "x"}}},
        ):
            await server_side.send_all(encode({"body": body}))
        await server_side.send_all(
            encode(
                {
                    "refs": request["id"],
                    "body": {
                        "type": "OBJ-CMD",
                        "receipt": {"03": "r1", "04": "r2", "06": "r3"},
                        "error": {"05": "no such UAV"},
                    },
                }
            )
        )
        await server_side.send_all(
            encode({"body": {"type": "ASYNC-RESP", "id": "r2", "result": "text"}})
        )
        await server_side.send_all(
            encode({"body": {"type": "ASYNC-TIMEOUT", "ids": ["r3"]}})
        )

    uavs = ["03", "04", "05", "06", "07"]
    async with trio.open_nursery() as nursery:
        nursery.start_soon(server)
        reply = await client.request(
            {"type": "OBJ-CMD", "ids": uavs},
            on_status=lambda uav, status: statuses.append((uav, status)),
        )
    assert reply.results == {"03": {"complete": True}, "04": "text"}
    assert reply.errors == {
        "05": "no such UAV",
        "06": "server stopped reporting progress",
        "07": "server omitted this UAV",
    }
    assert statuses == [("04", {"phase": "x"})]
    assert receipts_from(reply, uavs)["03"] == {"complete": True}
    assert receipts_from(reply, uavs)["04"]["complete"] is False
    assert receipts_from(reply, uavs)["06"] == {
        "complete": False,
        "error": "server stopped reporting progress",
    }


# ---- command line against a fake server ---------------------------------------


async def fake_server(fleet: FakeFleet, receipts: set[str], task_status):
    encode = create_json_encoder()

    async def connection(stream):
        incoming = ParserChannel(stream.receive_some, create_json_parser())
        count = 0
        while True:
            try:
                message = await incoming.receive()
            except (trio.EndOfChannel, trio.BrokenResourceError):
                return
            body = message["body"]
            kind, uavs = body["type"], body["ids"]
            if kind == "UAV-INF":
                status = {
                    u: ({"armed": fleet.armed[u]} if u in fleet.armed else {})
                    for u in uavs
                }
                await stream.send_all(
                    encode(
                        {
                            "refs": message["id"],
                            "body": {"type": kind, "status": status},
                        }
                    )
                )
                continue
            answers = {}
            for uav in uavs:
                if kind == "PRM-GET":
                    values, errors = await fleet.read([uav], body["name"])
                    answers[uav] = (
                        ("result", values[uav])
                        if uav in values
                        else ("error", errors[uav])
                    )
                else:
                    error = await fleet.write(uav, body["name"], body["value"])
                    answers[uav] = (
                        ("error", error)
                        if error
                        else ("result", fleet.params[uav][body["name"]])
                    )
            reply = {"type": kind, "result": {}, "error": {}, "receipt": {}}
            later = []
            for uav, (key, value) in answers.items():
                if uav in receipts:
                    count += 1
                    reply["receipt"][uav] = f"r{count}"
                    later.append({"type": "ASYNC-RESP", "id": f"r{count}", key: value})
                else:
                    reply[key][uav] = value
            await stream.send_all(encode({"refs": message["id"], "body": reply}))
            for item in later:
                await stream.send_all(encode({"body": item}))

    listeners = await trio.open_tcp_listeners(0, host="127.0.0.1")
    task_status.started(listeners[0].socket.getsockname()[1])
    await trio.serve_listeners(connection, listeners)


async def run_cli(fleet, argv, receipts=()):
    async with trio.open_nursery() as nursery:
        port = await nursery.start(fake_server, fleet, set(receipts))
        args = cli.parse_args([*argv, "--port", str(port)])
        names, desired = cli.prepare(args)
        report, code = await cli.run(args, names, desired)
        nursery.cancel_scope.cancel()
    return report, code


RC = {"FLTMODE1": 0, "FLTMODE5": 6, "RC7_OPTION": 153, "RCMAP_YAW": 4}


def rc_fleet():
    reference = dict(RC)
    other = {**RC, "FLTMODE5": 0, "RC7_OPTION": 0}
    return fleet_with(**{"07": reference, "03": other, "04": dict(RC)})


async def test_cli_compare_against_a_reference():
    fleet = rc_fleet()
    fleet.armed["03"] = True
    names = [arg for n in RC for arg in ("--name", n)]
    report, code = await run_cli(
        fleet,
        ["compare", "--uav", "03", "--uav", "04", "--reference", "07", *names],
        receipts={"04"},
    )
    assert code == 1 and report["ok"] is False
    assert fleet.writes == []
    assert report["uavs"]["03"]["differences"] == [
        {"name": "FLTMODE5", "before": 0, "desired": 6},
        {"name": "RC7_OPTION", "before": 0, "desired": 153},
    ]
    assert report["uavs"]["04"]["status"] == "unchanged"
    text = cli.render(report)
    assert "03 differs 2: FLTMODE5 0 -> 6, RC7_OPTION 0 -> 153" in text
    assert "04 unchanged" in text
    assert "warning 03: reports armed" in text
    assert text.endswith("NOT OK")


async def test_cli_apply_then_compare_is_clean():
    fleet = rc_fleet()
    argv = ["--uav", "03", "--uav", "04", "--reference", "07"]
    argv += [arg for n in RC for arg in ("--name", n)]
    report, code = await run_cli(fleet, ["apply", *argv])
    assert code == 0, report
    assert fleet.writes == [("03", "FLTMODE5", 6.0), ("03", "RC7_OPTION", 153.0)]
    assert report["uavs"]["03"]["status"] == "applied"
    assert "03 applied 2: FLTMODE5 0 -> 6, RC7_OPTION 0 -> 153" in cli.render(report)
    report, code = await run_cli(fleet, ["compare", *argv])
    assert code == 0 and report["ok"]


async def test_cli_apply_reports_a_stopped_drone(tmp_path):
    fleet = rc_fleet()
    fleet.blind_after_write.add("03")
    values = tmp_path / "rc.json"
    values.write_text('{"RC7_OPTION": 153, "FLTMODE5": 6}')
    report, code = await run_cli(
        fleet, ["apply", "--uav", "03", "--values", str(values)], receipts={"03"}
    )
    assert code == 1
    changes = report["uavs"]["03"]["changes"]
    assert [(c["name"], c["status"]) for c in changes] == [
        ("RC7_OPTION", "unverified"),
        ("FLTMODE5", "not-attempted"),
    ]
    line = cli.render(report).splitlines()[1]
    assert line.startswith("03 stopped at RC7_OPTION: unverified (")
    assert line.endswith("not attempted: FLTMODE5")


async def test_cli_read_marks_differences_and_saves_a_values_file(tmp_path):
    fleet = rc_fleet()
    report, code = await run_cli(
        fleet,
        ["read", "--uav", "03", "--uav", "07", "--name", "FLTMODE5", "--name", "NOPE"],
    )
    assert code == 1
    assert report["uavs"]["03"]["errors"] == {"NOPE": "No such parameter: NOPE"}
    lines = cli.render(report).splitlines()
    assert lines[0].split() == ["NAME", "03", "07"]
    assert lines[1].split() == ["*", "FLTMODE5", "0", "6"]
    assert lines[2].split() == ["NOPE", "?", "?"]

    saved = tmp_path / "ref.json"
    report, code = await run_cli(
        fleet, ["read", "--uav", "07", "--profile", "rc-switches", "--save", str(saved)]
    )
    assert code == 1  # the fake FC lacks most of the profile; nothing is saved
    assert not saved.exists()
    report, code = await run_cli(
        fleet,
        [
            "read",
            "--uav",
            "07",
            *[a for n in RC for a in ("--name", n)],
            "--save",
            str(saved),
        ],
    )
    assert code == 0
    assert json.loads(saved.read_text()) == RC


async def test_cli_unreadable_reference_writes_nothing():
    fleet = rc_fleet()
    report, code = await run_cli(
        fleet, ["apply", "--uav", "03", "--reference", "07", "--name", "NOPE"]
    )
    assert code == 1
    assert report["error"] == "reference 07 is not fully readable"
    assert fleet.writes == []


@pytest.mark.parametrize(
    "argv, message",
    [
        (["read", "--uav", "03"], "select parameters"),
        (["compare", "--uav", "03", "--reference", "03", "--name", "A"], "must not"),
        (
            ["read", "--uav", "03", "--uav", "04", "--name", "A", "--save", "x"],
            "one --uav",
        ),
        (["compare", "--uav", "03", "--values", "/nonexistent.json"], "cannot read"),
    ],
)
def test_cli_usage_errors_exit_2(argv, message, capsys):
    assert cli.main(argv) == 2
    assert message in capsys.readouterr().out


def test_cli_values_and_names_are_exclusive(tmp_path):
    values = tmp_path / "v.json"
    values.write_text('{"A": 1}')
    args = cli.parse_args(
        ["apply", "--uav", "03", "--values", str(values), "--name", "A"]
    )
    with pytest.raises(ValueError, match="file selects"):
        cli.prepare(args)


async def test_cli_unreachable_server_exits_1(capsys):
    listeners = await trio.open_tcp_listeners(0, host="127.0.0.1")
    port = listeners[0].socket.getsockname()[1]
    for listener in listeners:
        await listener.aclose()
    code = await trio.to_thread.run_sync(
        partial(
            cli.main,
            ["read", "--uav", "03", "--name", "A", "--port", str(port), "--json"],
        )
    )
    assert code == 1
    assert json.loads(capsys.readouterr().out)["ok"] is False
