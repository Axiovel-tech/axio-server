"""axio-fc-params: read, compare and apply flight-controller parameters
through a running Axio Server (PRM-GET / PRM-SET)."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import trio

from ..flockwave_client import FlockwaveClient
from .core import (
    LINK_ERRORS,
    PROFILES,
    DronePlan,
    Snapshot,
    apply,
    check_name,
    desired_from_json,
    mark_deadline,
    plan,
    read,
    shortest,
)

__all__ = ("main",)

EXIT_OK, EXIT_NOT_OK, EXIT_USAGE = 0, 1, 2


class ServerLink:
    def __init__(self, client: FlockwaveClient):
        self._client = client

    async def read(
        self, uavs: list[str], name: str
    ) -> tuple[dict[str, Any], dict[str, str]]:
        reply = await self._client.request(
            {"type": "PRM-GET", "ids": uavs, "name": name}
        )
        return reply.results, reply.errors

    async def write(self, uav: str, name: str, value: float) -> str | None:
        reply = await self._client.request(
            {"type": "PRM-SET", "ids": [uav], "name": name, "value": value}
        )
        return reply.errors.get(uav)

    async def armed(self, uavs: list[str]) -> dict[str, bool | None]:
        """The ``armed`` key of UAV-INF; ``None`` when the server does not know."""
        reply = await self._client.request({"type": "UAV-INF", "ids": uavs})
        status = reply.body.get("status") or {}
        return {uav: (status.get(uav) or {}).get("armed") for uav in uavs}


@asynccontextmanager
async def server_link(host: str, port: int) -> AsyncIterator[ServerLink]:
    async with FlockwaveClient.open(host, port) as client:
        yield ServerLink(client)


def number(value: float) -> int | float:
    return int(value) if float(value).is_integer() else shortest(value)


def text(value: float) -> str:
    return str(number(value))


def selected_names(args: argparse.Namespace) -> list[str]:
    names = [n for profile in args.profile or () for n in PROFILES[profile]]
    names += [check_name(n.upper()) for n in args.name or ()]
    return list(dict.fromkeys(names))


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--host", default="127.0.0.1")
    common.add_argument(
        "--port", type=int, default=5001, help="server TCP port (default 5001)"
    )
    common.add_argument("--json", action="store_true", help="one JSON document")
    common.add_argument(
        "--timeout",
        type=float,
        default=120.0,
        help="whole-run deadline in seconds; partial results are reported",
    )
    common.add_argument(
        "--uav", action="append", required=True, help="server UAV ID (repeatable)"
    )
    common.add_argument("--name", action="append", help="parameter (repeatable)")
    common.add_argument(
        "--profile", action="append", choices=sorted(PROFILES), help="named set"
    )

    root = argparse.ArgumentParser(prog="axio-fc-params", description=__doc__)
    commands = root.add_subparsers(dest="command", required=True)
    p = commands.add_parser(
        "read", parents=[common], help="read parameters; marks values that differ"
    )
    p.add_argument(
        "--save", type=Path, help="write {NAME: value} of the single --uav to FILE"
    )
    for command, help_text in (
        ("compare", "show what apply would write (no writes)"),
        ("apply", "write differing values in order, reading each one back"),
    ):
        p = commands.add_parser(command, parents=[common], help=help_text)
        source = p.add_mutually_exclusive_group(required=True)
        source.add_argument("--reference", help="server UAV ID to copy values from")
        source.add_argument(
            "--values",
            type=Path,
            help="JSON {NAME: number}; its order is the write order",
        )
    return root.parse_args(argv)


def prepare(args: argparse.Namespace) -> tuple[list[str], dict[str, float] | None]:
    """The selected names and, for --values, the desired values."""
    args.uav = list(dict.fromkeys(args.uav))
    names = selected_names(args)
    desired = None
    if args.command != "read" and args.values is not None:
        if names:
            raise ValueError("with --values the file selects the parameters")
        try:
            data = json.loads(args.values.read_text())
        except (OSError, ValueError) as error:
            raise ValueError(f"cannot read {args.values}: {error}") from None
        desired = desired_from_json(data)
        names = list(desired)
    if not names:
        raise ValueError("select parameters with --name or --profile")
    if args.command != "read" and args.reference in args.uav:
        raise ValueError("--reference must not also be a --uav")
    if args.command == "read" and args.save and len(args.uav) != 1:
        raise ValueError("--save needs exactly one --uav")
    return names, desired


async def run(
    args: argparse.Namespace, names: list[str], desired: dict[str, float] | None
) -> tuple[dict[str, Any], int]:
    reference = getattr(args, "reference", None)
    readers = [*args.uav, *([reference] if reference else [])]
    snapshot = Snapshot()
    armed: dict[str, bool | None] = {}
    plans: list[DronePlan] = []
    report: dict[str, Any] = {"command": args.command}

    with trio.move_on_after(args.timeout) as deadline:
        # Closed before applying: an idle connection would leave the
        # server's notifications unread.
        async with server_link(args.host, args.port) as link:
            armed = await link.armed(args.uav)
            await read(link, readers, names, snapshot)
        if reference is not None:
            if not snapshot.complete_for(reference):
                report["error"] = f"reference {reference} is not fully readable"
            else:
                desired = {n: snapshot.values[reference][n] for n in names}
        if desired is not None:
            plans = plan(args.uav, desired, snapshot)
            if args.command == "apply":
                await apply(lambda: server_link(args.host, args.port), plans)
    if deadline.cancelled_caught:
        report["error"] = f"deadline of {args.timeout:g} s reached"
        mark_deadline(plans)
        if not plans and desired is not None:
            plans = plan(args.uav, desired, snapshot)

    warnings = {uav: ["reports armed"] for uav, value in armed.items() if value}
    if args.command == "read":
        report["names"] = names
        report["uavs"] = {
            uav: {
                "values": {n: number(v) for n, v in snapshot.values[uav].items()},
                "errors": snapshot.errors[uav],
                **({"warnings": warnings[uav]} if uav in warnings else {}),
            }
            for uav in args.uav
            if uav in snapshot.values
        }
        complete = all(snapshot.complete_for(uav) for uav in args.uav)
        ok = complete and "error" not in report and len(report["uavs"]) == len(args.uav)
        if ok and args.save:
            values = report["uavs"][args.uav[0]]["values"]
            args.save.write_text(json.dumps(values, indent=1) + "\n")
            report["saved"] = str(args.save)
    else:
        report["source"] = (
            {"reference": reference} if reference else {"values": str(args.values)}
        )
        if desired is not None:
            report["desired"] = {n: number(v) for n, v in desired.items()}
        report["uavs"] = {
            drone.uav: drone_json(drone, args.command, warnings.get(drone.uav))
            for drone in plans
        }
        good = {"unchanged", "applied"} if args.command == "apply" else {"unchanged"}
        ok = (
            "error" not in report
            and len(plans) == len(args.uav)
            and all(d.status in good for d in plans)
        )
    report["ok"] = ok
    return report, EXIT_OK if ok else EXIT_NOT_OK


def drone_json(
    drone: DronePlan, command: str, warnings: list[str] | None
) -> dict[str, Any]:
    data: dict[str, Any] = {
        "status": drone.status,
        "before": {n: number(v) for n, v in drone.before.items()},
    }
    if drone.blocked:
        data["blocked"] = drone.blocked
    if drone.error:
        data["error"] = drone.error
    if command == "compare":
        data["differences"] = [
            {"name": c.name, "before": number(c.before), "desired": number(c.desired)}
            for c in drone.changes
        ]
    else:
        data["changes"] = [
            {
                "name": c.name,
                "status": c.status,
                "before": number(c.before),
                "desired": number(c.desired),
                **({"actual": number(c.actual)} if c.actual is not None else {}),
                **({"error": c.error} if c.error else {}),
            }
            for c in drone.changes
        ]
    if warnings:
        data["warnings"] = warnings
    return data


def render(report: dict[str, Any]) -> str:
    lines = []
    uavs: dict[str, dict[str, Any]] = report.get("uavs", {})
    if report["command"] == "read":
        lines += render_table(report.get("names", []), uavs)
    elif "source" in report:
        source = report["source"]
        origin = (
            f"reference {source['reference']}"
            if "reference" in source
            else source["values"]
        )
        lines.append(
            f"desired: {len(report.get('desired', {}))} parameters from {origin}"
        )
        for uav, data in uavs.items():
            lines.append(f"{uav} {render_drone(data)}")
    for uav, data in uavs.items():
        for warning in data.get("warnings", ()):
            lines.append(f"warning {uav}: {warning}")
    if "error" in report:
        lines.append(f"error: {report['error']}")
    if "saved" in report:
        lines.append(f"saved {report['saved']}")
    lines.append("ok" if report["ok"] else "NOT OK")
    return "\n".join(lines)


def render_table(names: list[str], uavs: dict[str, dict[str, Any]]) -> list[str]:
    ids = list(uavs)
    rows = [["", "NAME", *ids]]
    for name in names:
        cells = [
            text(uavs[u]["values"][name]) if name in uavs[u]["values"] else "?"
            for u in ids
        ]
        known = {c for c in cells if c != "?"}
        rows.append(["*" if len(known) > 1 else "", name, *cells])
    widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]))]
    lines = [
        "  ".join(cell.ljust(w) for cell, w in zip(row, widths)).rstrip()
        for row in rows
    ]
    for uav in ids:
        for name, error in uavs[uav]["errors"].items():
            lines.append(f"? {uav} {name}: {error}")
    return lines


def render_drone(data: dict[str, Any]) -> str:
    status = data["status"]
    if status == "blocked":
        reasons = ", ".join(f"{n} ({e})" for n, e in data["blocked"].items())
        return f"blocked, nothing written: {reasons}"
    if status == "unchanged":
        return "unchanged"
    if "differences" in data:
        items = data["differences"]
        return f"differs {len(items)}: " + ", ".join(
            f"{c['name']} {text(c['before'])} -> {text(c['desired'])}" for c in items
        )
    changes = data["changes"]
    done = [c for c in changes if c["status"] == "applied"]
    parts = (
        [
            f"applied {len(done)}: "
            + ", ".join(
                f"{c['name']} {text(c['before'])} -> {text(c['desired'])}" for c in done
            )
        ]
        if done
        else []
    )
    stop = next(
        (c for c in changes if c["status"] not in ("applied", "not-attempted")), None
    )
    if stop is not None:
        actual = f", drone holds {text(stop['actual'])}" if "actual" in stop else ""
        parts.insert(
            0,
            f"stopped at {stop['name']}: {stop['status']} ({stop.get('error')}{actual})",
        )
    rest = [c["name"] for c in changes if c["status"] == "not-attempted"]
    if rest:
        parts.append("not attempted: " + ", ".join(rest))
    if "error" in data and stop is None:
        parts.insert(0, f"stopped: {data['error']}")
    return "; ".join(parts)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        names, desired = prepare(args)
    except ValueError as error:
        report = {"command": args.command, "ok": False, "error": str(error)}
        print(json.dumps(report, indent=1) if args.json else render(report))
        return EXIT_USAGE
    try:
        report, code = trio.run(run, args, names, desired)
    except LINK_ERRORS as error:
        report = {
            "command": args.command,
            "ok": False,
            "error": f"server {args.host}:{args.port}: {error}",
        }
        code = EXIT_NOT_OK
    print(json.dumps(report, indent=1) if args.json else render(report))
    return code


if __name__ == "__main__":
    sys.exit(main())
