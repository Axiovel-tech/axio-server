# Flight-controller parameters (`axio-fc-params`)

Read, compare and copy ArduPilot parameters across drones through the running
server (PRM-GET, PRM-SET, UAV-INF). It needs no server change, so it works
against whatever server is already up. `--port` is the server's TCP JSON port
(5001 by default).

```bash
# Read: one row per parameter, one column per drone; * marks rows that differ
axio-fc-params read --uav 03 --uav 04 --uav 07 --profile rc-switches

# Keep a reviewed reference: a flat {NAME: value} file in read order
axio-fc-params read --uav 07 --profile rc-switches --save rc-07.json

# What apply would write (no writes). Exit 0 = already identical
axio-fc-params compare --uav 03 --uav 04 --reference 07 --profile rc-switches
axio-fc-params compare --uav 03 --values rc-07.json

# Write the differences, then run compare again only if apply did not exit 0
axio-fc-params apply --uav 03 --uav 04 --reference 07 --profile rc-switches
```

Profiles: `rc-switches` (FLTMODE_CH, FLTMODE1-6, RC1-16_OPTION, RCMAP_*) and
`nav-tuning` (the 25 parameters that X-RTLS-VERIFY's in-depth pass compares
across drones; when Control warns that they differ, copy them from a good
drone with this tool). `--name` adds single parameters. With `--values`, the
file selects the parameters and its order is the write order.

## What apply does

1. Checks the input before talking to the server: names, and values the
   MAVLink float can carry (no NaN, no float32 overflow, no integer the float
   would round). A bad value anywhere in the file stops the run with exit 2.
2. Reads every selected parameter from every drone (and the reference).
   A drone that cannot read one of them is `blocked`: nothing is written to it.
3. Skips values the drone already holds (same 32-bit wire value).
4. Writes the rest one by one in order with PRM-SET and reads each one back
   with PRM-GET. The first change that does not read back as written stops
   that drone; other drones carry on. There is no rollback.

Change outcomes: `applied` (read back as written), `failed` (the drone holds
`actual`, e.g. an integer parameter truncated a fractional value),
`unverified` (the write may or may not have landed: read it before retrying),
`not-attempted` (after a stop or the deadline). Drone status: `unchanged`,
`applied`, `differs` (compare), `stopped`, `blocked`.

A drone whose UAV-INF says `armed` gets a `warning` line; the tool still
writes. Changes to parameters that take effect at boot need a reboot, which
this tool does not do.

## Output and exit codes

Text by default: for compare and apply one line per drone, then `ok` or
`NOT OK`. `--json` prints one document with the same content (`ok`, `uavs`,
per drone `status`, `before`, `differences` or `changes`, `blocked`,
`warnings`; `error` for a run-level failure).

| Exit | Meaning |
|---|---|
| 0 | read complete / no differences / every change applied |
| 1 | differences remain, something failed or was unreadable, server unreachable, or `--timeout` reached (partial results are printed) |
| 2 | invalid input; nothing was read or written |
