import os
import shutil
import socket
import subprocess
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest
from redis import Redis
from redis.exceptions import ConnectionError

from feature_replay.contracts import Order
from feature_replay.online import Replay, Store


@contextmanager
def _redis_process(executable: str, directory: Path, port: int) -> Iterator[Redis]:
    with (
        subprocess.Popen(
            [
                executable,
                "--bind",
                "127.0.0.1",
                "--port",
                str(port),
                "--dir",
                str(directory),
                "--save",
                "",
                "--appendonly",
                "yes",
                "--appendfsync",
                "always",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        ) as process,
        Redis(host="127.0.0.1", port=port, socket_timeout=1) as redis,
    ):
        try:
            for _ in range(100):
                if process.poll() is not None:
                    pytest.fail("Isolated AOF Redis exited during startup")
                try:
                    redis.ping()
                    break
                except ConnectionError:
                    time.sleep(0.05)
            else:
                pytest.fail("Isolated AOF Redis did not start")
            yield redis
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=10)


def test_replay_resumes_after_redis_process_restart(tmp_path: Path) -> None:
    executable = os.getenv("FEATURE_REPLAY_TEST_REDIS_SERVER") or shutil.which("redis-server")
    if executable is None:
        pytest.skip("Set FEATURE_REPLAY_TEST_REDIS_SERVER to test Redis AOF recovery")
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    orders = [Order("first", "alice", 0, 0, 100), Order("second", "alice", 1, 1, 200)]

    def stop(phase: str, offset: int) -> None:
        if phase == "after" and offset == 0:
            raise RuntimeError("interrupted")

    with _redis_process(executable, tmp_path, port) as redis:
        pending = Store(redis, "pending")
        with pytest.raises(RuntimeError, match="interrupted"):
            Replay(pending, orders).advance(1, on_order=stop)
        assert pending.checkpoint() == 1
    with _redis_process(executable, tmp_path, port) as redis:
        pending = Store(redis, "pending")
        assert pending.checkpoint() == 1
        assert pending.read("alice") is None
        Replay(pending, orders).advance(1)
        clean = Store(redis, "clean")
        Replay(clean, orders).advance(1)
        assert pending.checkpoint() == len(orders)
        assert pending.digest() == clean.digest()
