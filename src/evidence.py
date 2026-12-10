"""Evidence folder writer: command / output / meta / result."""

from __future__ import annotations

import json
import os
import platform
import sys
import time
from typing import Any

from .config import SEED, evidence_dir


class _Tee:
    def __init__(self, *streams):
        self.streams = streams

    def write(self, data):
        for s in self.streams:
            s.write(data)
            s.flush()
        return len(data)

    def flush(self):
        for s in self.streams:
            s.flush()


class Evidence:
    def __init__(self, name: str, command: str):
        self.name = name
        self.command = command
        self.dir = os.path.join(evidence_dir(), name)
        self.start = time.time()
        self._old_stdout = None
        self._log = None

    def __enter__(self):
        os.makedirs(self.dir, exist_ok=True)
        with open(os.path.join(self.dir, "command.txt"), "w", encoding="utf-8") as f:
            f.write(self.command + "\n")
        with open(os.path.join(self.dir, "meta.txt"), "w", encoding="utf-8") as f:
            f.write(f"timestamp={time.strftime('%Y-%m-%d %H:%M:%S')}\n")
            f.write(f"python={sys.version.split()[0]}\n")
            f.write(f"platform={platform.platform()}\n")
            f.write(f"cwd={os.getcwd()}\n")
            f.write(f"seed={SEED}\n")
            f.write(f"command={self.command}\n")
        self._log = open(os.path.join(self.dir, "output.log"), "w", encoding="utf-8")
        self._old_stdout = sys.stdout
        sys.stdout = _Tee(self._old_stdout, self._log)
        return self

    def result(self, data: dict[str, Any]) -> None:
        payload = dict(data)
        payload.setdefault("elapsed_s", round(time.time() - self.start, 3))
        with open(os.path.join(self.dir, "result.json"), "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)

    def __exit__(self, exc_type, exc, tb):
        sys.stdout = self._old_stdout
        if self._log:
            self._log.close()
        if exc_type is not None:
            with open(os.path.join(self.dir, "result.json"), "w", encoding="utf-8") as f:
                json.dump({"error": repr(exc), "elapsed_s": round(time.time() - self.start, 3)},
                          f, ensure_ascii=False, indent=2)
        return False
