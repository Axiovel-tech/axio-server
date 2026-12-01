"""Minimal Flockwave client for the command-line tools of this extension.

One request at a time per connection. A multi-UAV request is answered
immediately for some UAVs and through receipts (``ASYNC-RESP``) for the
others; ``request()`` returns when every UAV has an answer.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, cast

import trio
from flockwave.channels import ParserChannel
from flockwave.encoders.json import create_json_encoder
from flockwave.parsers.json import create_json_parser

__all__ = ("FlockwaveClient", "Reply")


@dataclass
class Reply:
    """Per-UAV outcome of one request; every requested UAV is in exactly one
    of ``results`` and ``errors``."""

    body: dict[str, Any] = field(default_factory=dict)
    """The immediate response body."""

    results: dict[str, Any] = field(default_factory=dict)
    errors: dict[str, str] = field(default_factory=dict)


class FlockwaveClient:
    def __init__(self, stream: trio.abc.Stream):
        self._stream = stream
        self._messages: ParserChannel[dict[str, Any]] = ParserChannel(
            stream.receive_some, cast(Any, create_json_parser())
        )
        self._encode = create_json_encoder()
        self._sequence = 0
        self._pending: dict[str, str] = {}

    @classmethod
    @asynccontextmanager
    async def open(
        cls, host: str = "127.0.0.1", port: int = 5001
    ) -> AsyncIterator[FlockwaveClient]:
        async with await trio.open_tcp_stream(host, port) as stream:
            yield cls(stream)

    async def send(self, body: dict[str, Any]) -> str:
        self._sequence += 1
        identifier = f"axio-cli-{self._sequence}"
        message = {"$fw.version": "1.0", "id": identifier, "body": body}
        await self._stream.send_all(self._encode(message))
        return identifier

    async def request(
        self,
        body: dict[str, Any],
        *,
        on_status: Callable[[str, Any], None] | None = None,
        timeout: float | None = None,
    ) -> Reply:
        """Sends a request whose ``ids`` are UAV IDs and collects the answers.

        ``on_status(uav, object)`` receives ``ASYNC-ST`` progress. A UAV still
        unanswered after ``timeout`` seconds gets an error; the others keep
        their answers.
        """
        uavs = list(body.get("ids") or [])
        reply = Reply()
        with trio.move_on_after(timeout if timeout is not None else float("inf")):
            identifier = await self.send(body)
            early: list[dict[str, Any]] = []
            answered = False
            while not answered or self._pending:
                message = await self._messages.receive()
                incoming = message.get("body", {})
                if message.get("refs") == identifier:
                    answered = True
                    self._accept(incoming, uavs, reply)
                    for item in early:
                        self._handle(item, reply, on_status)
                elif not answered:
                    early.append(incoming)
                else:
                    self._handle(incoming, reply, on_status)
        for uav in uavs:
            if uav not in reply.results and uav not in reply.errors:
                reply.errors[uav] = f"no answer within {timeout:g} s"
        self._pending.clear()
        return reply

    async def cancel(self) -> None:
        """Cancels the receipts of the request in progress on the server."""
        if self._pending:
            await self.send({"type": "ASYNC-CANCEL", "ids": list(self._pending)})

    def _accept(self, body: dict[str, Any], uavs: list[str], reply: Reply) -> None:
        if body.get("type") == "ACK-NAK":
            raise RuntimeError(body.get("reason") or "server rejected the request")
        reply.body = body
        for uav, error in (body.get("error") or {}).items():
            reply.errors[uav] = str(error)
        reply.results.update(body.get("result") or {})
        self._pending = {
            receipt: uav for uav, receipt in (body.get("receipt") or {}).items()
        }
        for uav in uavs:
            if (
                uav not in reply.results
                and uav not in reply.errors
                and uav not in self._pending.values()
            ):
                reply.errors[uav] = "server omitted this UAV"

    def _handle(
        self,
        body: dict[str, Any],
        reply: Reply,
        on_status: Callable[[str, Any], None] | None,
    ) -> None:
        kind = body.get("type")
        receipt = body.get("id")
        if kind == "ASYNC-ST" and receipt in self._pending:
            if on_status is not None:
                on_status(
                    self._pending[receipt], body.get("progress", {}).get("object")
                )
        elif kind == "ASYNC-RESP" and receipt in self._pending:
            uav = self._pending.pop(receipt)
            if "error" in body:
                reply.errors[uav] = str(body["error"])
            else:
                reply.results[uav] = body.get("result")
        elif kind == "ASYNC-TIMEOUT":
            for receipt in body.get("ids", []):
                uav = self._pending.pop(receipt, None)
                if uav is not None:
                    reply.errors[uav] = "server stopped reporting progress"
