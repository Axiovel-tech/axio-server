# Flight-controller log collection (`axio-fc-logs`)

Downloads ArduPilot dataflash logs and keeps only files whose bytes are
proven complete: MAVFTP lists them and checks each file's CRC32; the bytes
travel as MAVFTP bursts (`--method mavftp`, the default) or LOG_DATA
messages (`--method log_data`).

```bash
# Through the running server: it keeps its MAVLink link and writes on its host
axio-fc-logs collect --uav 03 --uav 04 --dest /abs/path/logs --latest 3

# A flight controller on USB (or any pymavlink address), several in parallel
axio-fc-logs collect --direct 3=/dev/serial/by-id/usb-ArduPilot_... \
    --direct 4=/dev/ttyACM1 --dest logs --file 00000042.BIN
```

`--port` is the server's TCP JSON port (base port + 1, 5001 by default).
SITL keeps its logs in `logs`, not `/APM/LOGS`: pass `--log-dir logs`.
`--latest N` takes N log *files*; one file can hold several flights. `--list`
reports the selection with sizes and times (LOG_ENTRY, the file's mtime) and
changes nothing.

## What a run does

1. Refuses unless the autopilot of the expected system ID answers, is
   disarmed, and has no authorized (`SHOW_START_AUTH`) or scheduled
   (`SHOW_START_TIME`) show start. With `--min-battery-voltage`, it also
   refuses on a low or unreported battery.
2. Sets `LOG_DISARMED=0` so the open log stops growing, after saving the
   original value next to the system's lock
   (`~/.cache/axio-fc-logs/sysid-<N>.state.json`). A run killed before
   restoring leaves that file, and the next run for that system restores the
   saved original rather than the current 0, whichever link and `--dest` it
   uses.
3. Picks the newest `--latest` logs (by `LASTLOG.TXT`, since log numbers wrap),
   or the named `--file`s.
4. Downloads into `<name>.part`, records received ranges in
   `<name>.part.json` after syncing the data, and refetches gaps. A rerun
   resumes from the record, whichever method wrote it.
5. Publishes `<name>` only when the flight controller's whole-file CRC32
   equals the local one; the receipt `<name>.json` adds the SHA-256. A
   mismatch discards the partial copy. An existing verified copy is reused
   after checking its SHA-256; one that no longer matches its receipt, or
   whose remote file has since grown, is reported and left untouched.
6. Stops if the vehicle arms or the battery drops below the limit.
7. Restores `LOG_DISARMED` and verifies the readback, also after a failure or
   cancellation (Ctrl-C cancels the server-side run too).

## Transfer methods

- LOG_DATA is paced by ArduPilot's main loop, MAVFTP bursts by a delay of
  3000 x packet size / baud rate per packet, meant to use 1/3 of the UART.
  Measured on D16 over the 2 Mbaud tag link (2026-12-01, disarmed, 6.5 MB
  logs, two runs each, identical files): MAVFTP 58.5 kB/s of log bytes,
  LOG_DATA 45-49 kB/s; the collector before this fix managed 13 kB/s.
- ArduPilot numbers LOG_DATA logs by list position, oldest = 1
  (`log_num_from_list_entry`), not by file name. The id is derived from the
  MAVFTP listing and LASTLOG.TXT and used only when its LOG_ENTRY size equals
  the file's size; otherwise that file goes over MAVFTP (`selected[].
  log_data_unavailable` says why). The CRC32 of the named file guards the rest.
- ArduPilot ignores a LOG_REQUEST_DATA while it still sends the previous
  range, so after a quiet second the collector sends LOG_REQUEST_END first.
- ArduPilot 4.7 bursts 2000 MAVFTP replies (500 before) and serves no other
  request until the burst ends. Clients that keep only the first 500 make it
  send every byte four times; this was the 13 kB/s of 2026-11-30.
  After a burst goes quiet the collector probes with one READ_FILE (its
  retries are answered from cache) instead of queueing another burst.

## Output

Per vehicle (`<dest>/<uav id>/` or `<dest>/sysid-<n>/` for direct links):
the verified logs, their receipts, `manifest.json` (all verified files),
`status.json` (latest status), and one `run-<time>.json` run receipt per
run, including the transport and the provenance of the code that ran.

Standard output is JSON lines: a fixed-field `status` event per vehicle per
`--status-interval` (`phase`: guarding, closing, listing, transferring,
verifying, restoring, done or failed; bytes, rate, ETA, battery), then one
`summary` with each vehicle's selection. `rate_Bps` counts new log bytes
only, averaged over the last 12 status intervals; each file receipt adds the
`method` and its own `rate_Bps` over `fetch_s` (CRC check excluded).
The exit status is 0 only when every selected file is verified and
`LOG_DISARMED` was restored, or, with `--list`, when the selection was read.
