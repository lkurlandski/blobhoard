"""The protocol of the metadata cache helper, with a stand-in for the step that needs root."""

import os
import stat
import threading
import time
from pathlib import Path

import metadata_cache


def test_each_request_is_answered_after_the_drop(tmp_path: Path) -> None:
    address = tmp_path / "helper.sock"
    drops: list[int] = []
    assert not metadata_cache.request(address)

    def drop() -> None:
        time.sleep(0.05)
        drops.append(1)

    threading.Thread(
        target=metadata_cache.serve, args=(address, os.getuid(), drop), daemon=True
    ).start()
    while not metadata_cache.request(address):
        time.sleep(0.01)
    assert len(drops) == 1
    assert metadata_cache.request(address)
    assert len(drops) == 2
    assert stat.S_IMODE(address.stat().st_mode) == 0o600
