"""End-to-end check of ``axio-fc-params`` against two ArduPilot SITL vehicles
and a live server.

Not collected by pytest (no ``test_`` prefix). Run from the server checkout,
with ``ARDUPILOT_SITL`` and ``SITL_DEFAULTS`` exported:

    heavy timeout 900 .venv/bin/python test/e2e/fc_params_sitl.py --work /tmp/fc-params-e2e

Vehicles 03 (the reference) and 04 reach the server over UDP. Every step
runs the installed ``axio-fc-params`` and checks its exit code and JSON.
Results go to ``<work>/results.json``.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from contextlib import ExitStack
from pathlib import Path

from fc_log_collection_sitl import process

SERVER_PORT = 25300
MAVLINK_PORT = 24850
VEHICLES = {"03": 7, "04": 8}
"""Server UAV ID -> SITL instance."""

TOOL = str(Path(sys.executable).with_name("axio-fc-params"))


def start(stack: ExitStack, work: Path) -> None:
    for uav, instance in VEHICLES.items():
        directory = work / f"sitl-{uav}"
        directory.mkdir(parents=True)
        args = [
            os.environ["ARDUPILOT_SITL"],
            "--model", "+",
            "--speedup", "1",
            f"-I{instance}",
            "--defaults", os.environ["SITL_DEFAULTS"],
            "--sysid", str(int(uav)),
            "--serial0", f"udpclient:127.0.0.1:{MAVLINK_PORT}",
        ]  # fmt: skip
        stack.enter_context(process(args, directory, directory / "sitl.out"))
    url = f"udp-listen://127.0.0.1:{MAVLINK_PORT}?broadcast_port={MAVLINK_PORT + 5}"
    config = {
        "PORT": SERVER_PORT,
        "EXTENSIONS": {
            "mavlink": {"enabled": True, "networks": {"mav": {"connections": [url]}}}
        },
    }
    path = work / "server.jsonc"
    path.write_text(json.dumps(config))
    server = [str(Path(sys.executable).with_name("skybrushd")), "-c", str(path)]
    stack.enter_context(process(server, work, work / "server.log"))


def tool(*args: str) -> tuple[int, dict]:
    command = [TOOL, *args, "--port", str(SERVER_PORT + 1), "--json"]
    done = subprocess.run(command, capture_output=True, text=True, timeout=180)
    try:
        report = json.loads(done.stdout)
    except ValueError:
        report = {"stdout": done.stdout, "stderr": done.stderr}
    return done.returncode, report


def wait_for_vehicles(timeout: float = 120) -> None:
    deadline = time.monotonic() + timeout
    while True:
        code, _ = tool("read", "--uav", "03", "--uav", "04", "--name", "SYSID_THISMAV")
        if code == 0:
            return
        if time.monotonic() > deadline:
            raise TimeoutError("vehicles 03 and 04 never became readable")
        time.sleep(2)


def scenarios(work: Path) -> dict[str, dict]:
    results: dict[str, dict] = {}

    def check(name: str, ok: bool, code: int, report: dict) -> None:
        results[name] = {"ok": ok, "exit": code, "report": report}
        print(name, "OK" if ok else "FAILED", flush=True)

    rc = ["--profile", "rc-switches"]
    code, report = tool("read", "--uav", "03", *rc, "--save", str(work / "ref.json"))
    reference = json.loads((work / "ref.json").read_text()) if code == 0 else {}
    check(
        "read the reference profile", code == 0 and len(reference) == 27, code, report
    )

    diverge = work / "diverge.json"
    diverge.write_text(
        json.dumps(
            {
                "FLTMODE5": (reference.get("FLTMODE5", 0) + 1) % 6,
                "RC7_OPTION": 0 if reference.get("RC7_OPTION") else 153,
            }
        )
    )
    code, report = tool("apply", "--uav", "04", "--values", str(diverge))
    changes = report.get("uavs", {}).get("04", {}).get("changes", [])
    check(
        "apply a values file in its order",
        code == 0
        and [c["name"] for c in changes] == ["FLTMODE5", "RC7_OPTION"]
        and all(c["status"] == "applied" for c in changes),
        code,
        report,
    )

    code, report = tool("compare", "--uav", "04", "--reference", "03", *rc)
    differences = report.get("uavs", {}).get("04", {}).get("differences", [])
    check(
        "compare finds exactly the differences",
        code == 1 and {d["name"] for d in differences} == {"FLTMODE5", "RC7_OPTION"},
        code,
        report,
    )

    code, report = tool("apply", "--uav", "04", "--reference", "03", *rc)
    status = report.get("uavs", {}).get("04", {}).get("status")
    check("apply from the reference", code == 0 and status == "applied", code, report)

    code, report = tool("compare", "--uav", "04", "--reference", "03", *rc)
    check("compare is clean after apply", code == 0, code, report)

    code, report = tool("apply", "--uav", "04", "--reference", "03", *rc)
    check(
        "a second apply writes nothing",
        code == 0 and report.get("uavs", {}).get("04", {}).get("changes") == [],
        code,
        report,
    )

    blocked = work / "blocked.json"
    blocked.write_text(json.dumps({"FLTMODE5": 5, "NO_SUCH_PARAM": 1}))
    code, report = tool("apply", "--uav", "04", "--values", str(blocked))
    drone = report.get("uavs", {}).get("04", {})
    _, after = tool("read", "--uav", "04", "--name", "FLTMODE5")
    untouched = after.get("uavs", {}).get("04", {}).get("values", {}).get(
        "FLTMODE5"
    ) == reference.get("FLTMODE5")
    check(
        "a missing parameter blocks every write to that drone",
        code == 1 and drone.get("status") == "blocked" and untouched,
        code,
        report,
    )

    fractional = work / "fractional.json"
    fractional.write_text(json.dumps({"FLTMODE5": 2.5, "FLTMODE6": 1}))
    code, report = tool("apply", "--uav", "04", "--values", str(fractional))
    changes = report.get("uavs", {}).get("04", {}).get("changes", [])
    check(
        "a fractional value for an integer parameter fails and stops the drone",
        code == 1
        and bool(changes)
        and changes[0]["status"] == "failed"
        and float(changes[0].get("actual", 2.5)).is_integer()
        and all(c["status"] == "not-attempted" for c in changes[1:]),
        code,
        report,
    )

    bad = work / "bad.json"
    bad.write_text('{"FLTMODE5": 1, "FLTMODE6": "x"}')
    code, report = tool("apply", "--uav", "04", "--values", str(bad))
    check("an invalid file is refused before any read", code == 2, code, report)

    code, report = tool("apply", "--uav", "04", "--reference", "03", *rc)
    check("restore 04 from the reference", code == 0, code, report)
    return results


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--work", type=Path, required=True)
    args = parser.parse_args()
    work = args.work.resolve()
    work.mkdir(parents=True, exist_ok=False)
    with ExitStack() as stack:
        start(stack, work)
        wait_for_vehicles()
        results = scenarios(work)
    (work / "results.json").write_text(json.dumps(results, indent=2) + "\n")
    passed = all(result["ok"] for result in results.values())
    print("ALL PASSED" if passed else "FAILURES", flush=True)
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
