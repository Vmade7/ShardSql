"""TCP client for shard RPC; supports soft partitions and timeouts."""

from __future__ import annotations

import json
import socket
from typing import Any


class ShardError(RuntimeError):
    def __init__(self, code: str, message: str = "", shard: int | None = None):
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.shard = shard


class ShardUnavailable(ShardError):
    def __init__(self, shard: int, message: str = "unavailable"):
        super().__init__("SHARD_UNAVAILABLE", message, shard)


class ShardClient:
    def __init__(self, shard_id: int, host: str, port: int, timeout: float = 5.0):
        self.shard_id = shard_id
        self.host = host
        self.port = port
        self.timeout = timeout
        self.dropped = False

    def call(self, req: dict[str, Any]) -> dict[str, Any]:
        if self.dropped:
            raise ShardUnavailable(self.shard_id, "soft partition")
        req = dict(req)
        req.setdefault("shard", self.shard_id)
        try:
            with socket.create_connection((self.host, self.port), timeout=self.timeout) as s:
                s.settimeout(self.timeout)
                s.sendall((json.dumps(req, ensure_ascii=False) + "\n").encode("utf-8"))
                buf = b""
                while not buf.endswith(b"\n"):
                    chunk = s.recv(65536)
                    if not chunk:
                        break
                    buf += chunk
        except (OSError, socket.timeout) as e:
            raise ShardUnavailable(self.shard_id, str(e)) from e
        if not buf:
            raise ShardUnavailable(self.shard_id, "empty response")
        try:
            resp = json.loads(buf.decode("utf-8"))
        except json.JSONDecodeError as e:
            raise ShardError("BAD_RESPONSE", str(e), self.shard_id) from e
        if not resp.get("ok", False):
            raise ShardError(resp.get("error", "ERROR"), resp.get("message", ""), self.shard_id)
        return resp

    def health(self) -> dict[str, Any]:
        return self.call({"op": "health"})

    def set_epoch(self, epoch: int) -> dict[str, Any]:
        return self.call({"op": "set_epoch", "epoch": epoch})
