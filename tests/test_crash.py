"""Kill the writer at random points, then restore from the remote alone.

Every save the writer was told had succeeded must be there, and no save may be
half there. FLASHDUCK_CRASH_ROUNDS sets how many kills to run.
"""

from __future__ import annotations

import os
import random
import shutil
import subprocess
import sys
import threading
from pathlib import Path

from flashduck import Store

ROUNDS = int(os.environ.get("FLASHDUCK_CRASH_ROUNDS", "6"))

WRITER = """
import sys
from flashduck import Store

path, url, endpoint, start = sys.argv[1], sys.argv[2], sys.argv[3] or None, int(sys.argv[4])
store = Store.open(path, url, endpoint_url=endpoint, take_over=True)
if "a" not in store.tables():
    store.create_table("a", {"id": "INTEGER"}, "id")
    store.create_table("b", {"id": "INTEGER", "pad": "VARCHAR"}, "id")
print("ready", flush=True)
for i in range(start, start + 100000):
    with store.transaction() as tx:
        tx.insert("a", {"id": i})
        tx.insert("b", {"id": i, "pad": "p" * 100})
    print(i, flush=True)
    if i % 25 == 24:
        store.compact(keep_days=0)
"""


def _run_and_kill(path: Path, url: str, endpoint: str | None, start: int, delay: float) -> list[int]:
    root = str(Path(__file__).resolve().parent.parent)
    env = {**os.environ, "PYTHONPATH": root + os.pathsep + os.environ.get("PYTHONPATH", "")}
    child = subprocess.Popen(
        [sys.executable, "-c", WRITER, str(path), url, endpoint or "", str(start)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env,
    )
    killer = None
    confirmed = []
    for line in child.stdout:
        if line.strip() == "ready":
            killer = threading.Timer(delay, child.kill)
            killer.start()
        else:
            confirmed.append(int(line))
    _, errors = child.communicate()
    assert killer is not None, f"The writer did not start:\n{errors}"
    killer.cancel()
    assert "Error" not in errors, errors
    return confirmed


def test_no_confirmed_save_is_lost(tmp_path, s3):
    url, endpoint = s3
    chance = random.Random(int(os.environ.get("FLASHDUCK_CRASH_SEED", "1")))
    confirmed: set[int] = set()
    start = 0
    folder = tmp_path / "machine0"
    for round_number in range(ROUNDS):
        saved = _run_and_kill(folder, url, endpoint, start, chance.uniform(0.0, 2.5))
        confirmed.update(saved)

        # The machine is gone: restore on a new one from the remote alone.
        shutil.rmtree(folder)
        folder = tmp_path / f"machine{round_number + 1}"
        Store.restore(folder, url, endpoint_url=endpoint)
        with Store.open(folder, read_only=True) as store:
            a = {r["id"] for r in store.query("SELECT id FROM a")}
            b = {r["id"] for r in store.query("SELECT id FROM b")}
        assert confirmed <= a, f"lost {sorted(confirmed - a)[:5]} in round {round_number}"
        assert a == b, "half a transaction was saved"
        start = max(a, default=start - 1) + 1
    assert confirmed, "no save completed in any round"


def test_the_same_folder_reopens_after_a_kill(tmp_path, s3):
    url, endpoint = s3
    confirmed = _run_and_kill(tmp_path / "m", url, endpoint, 0, 1.5)
    with Store.open(tmp_path / "m", url, endpoint_url=endpoint) as store:
        a = {r["id"] for r in store.query("SELECT id FROM a")}
        assert set(confirmed) <= a
        assert a == {r["id"] for r in store.query("SELECT id FROM b")}
