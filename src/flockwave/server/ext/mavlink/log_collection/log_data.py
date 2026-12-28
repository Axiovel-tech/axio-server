"""Bulk log reads with ArduPilot's LOG_REQUEST_DATA / LOG_DATA messages."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass

import trio
from trio.abc import ReceiveChannel

from .download import PartialFile
from .transport import FCTransport, MAVLinkMessage

__all__ = ("LogDataClient", "LogEntry", "LogDataSource", "list_entry")

LOG_DATA_SIZE = 90
"""Bytes in one full LOG_DATA message; a shorter one ends the requested range."""

REQUEST_BYTES = 4096 * LOG_DATA_SIZE
"""Bytes per LOG_REQUEST_DATA. ArduPilot drops a new request until the
previous range is sent, so a range costs one round trip; this keeps that
below 1 % of its time."""

_QUIET = 1.0
"""Seconds without a LOG_DATA message after which the rest of the range is
taken as lost; LOG_DATA lost on the way is never sent again by itself."""

_STALLED_PASSES = 8


@dataclass(frozen=True)
class LogEntry:
    id: int
    num_logs: int
    size: int
    time_utc: int


def list_entry(number: int, numbers: Iterable[int], last: int, max_files: int) -> int:
    """ArduPilot's LOG_ENTRY id of log file ``number``.

    ArduPilot lists logs by age, not by file number: the oldest is entry 1. The
    oldest is the smallest number above LASTLOG when the numbers have wrapped,
    else the smallest number (AP_Logger_File::find_oldest_log).
    """
    numbers = list(numbers)
    above = [n for n in numbers if n > last]
    oldest = min(above) if above else min(numbers)
    return (number - oldest) % max_files + 1


class LogDataClient:
    """LOG_ENTRY and LOG_DATA exchanges with one flight controller.

    The caller owns the LOG_ENTRY and LOG_DATA subscriptions.
    """

    def __init__(
        self,
        transport: FCTransport,
        entries: ReceiveChannel[MAVLinkMessage],
        data: ReceiveChannel[MAVLinkMessage],
        *,
        timeout: float = _QUIET,
        attempts: int = 4,
    ):
        self._transport = transport
        self._entries = entries
        self._data = data
        self._timeout = timeout
        self._attempts = attempts

    async def entry(self, log_id: int) -> LogEntry:
        for _ in range(self._attempts):
            await self._transport.send("LOG_REQUEST_LIST", start=log_id, end=log_id)
            with trio.move_on_after(self._timeout):
                while True:
                    message = await self._entries.receive()
                    if message.id == log_id:
                        return LogEntry(
                            message.id,
                            message.num_logs,
                            message.size,
                            message.time_utc,
                        )
        raise trio.TooSlowError(f"no LOG_ENTRY for log {log_id}")

    async def end(self) -> None:
        await self._transport.send("LOG_REQUEST_END")

    async def fill(
        self, log_id: int, part: PartialFile, on_data: Callable[[], None]
    ) -> None:
        """Requests the missing ranges of ``part`` until it is complete."""
        stalls = 0
        interrupted = False
        while gaps := part.coverage.gaps(part.size):
            before = part.coverage.covered
            start, end = gaps[0]
            end = min(end, start + REQUEST_BYTES)
            if interrupted:
                # ArduPilot ignores a new range while it still sends the old
                # one, which may run on for seconds after a link drop-out.
                await self.end()
            await self._transport.send(
                "LOG_REQUEST_DATA", id=log_id, ofs=start, count=end - start
            )
            interrupted = not await self._receive(log_id, start, end, part, on_data)
            await trio.to_thread.run_sync(part.checkpoint)
            stalls = 0 if part.coverage.covered > before else stalls + 1
            if stalls >= _STALLED_PASSES:
                raise trio.TooSlowError(f"transfer stalled at byte {start}")

    async def _receive(
        self,
        log_id: int,
        start: int,
        end: int,
        part: PartialFile,
        on_data: Callable[[], None],
    ) -> bool:
        """Writes LOG_DATA until the range [start, end) ends; False when it
        went quiet.

        Late messages of an earlier range of the same log are written too:
        each one carries its offset.
        """
        while True:
            message = None
            with trio.move_on_after(self._timeout):
                message = await self._data.receive()
            if message is None:
                return False
            if message.id != log_id:
                continue
            count = message.count
            if count:
                part.write(message.ofs, bytes(message.data[:count]))
                on_data()
            ended = count < LOG_DATA_SIZE or message.ofs + count >= end
            if ended and start <= message.ofs < end:
                return True


class LogDataSource:
    """One log read with LOG_DATA; its list entry was matched by size."""

    method = "log_data"

    def __init__(self, client: LogDataClient, entry: LogEntry):
        self._client = client
        self._entry = entry

    async def open(self) -> int:
        return self._entry.size

    async def fill(self, part: PartialFile, on_data: Callable[[], None]) -> None:
        await self._client.fill(self._entry.id, part, on_data)

    async def close(self) -> None:
        await self._client.end()
