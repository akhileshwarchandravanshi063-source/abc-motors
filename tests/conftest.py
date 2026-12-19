import shutil
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
SOURCE = ROOT / "data"


@pytest.fixture(scope="session")
def spark():
    from abc_motors.common import get_spark
    s = get_spark(local=True)
    yield s
    s.stop()


def land(root, batch, *files):
    d = Path(root) / "landing" / batch
    d.mkdir(parents=True, exist_ok=True)
    for f in files:
        shutil.copy(f, d)
    return d


def land_day(root, n):
    return land(root, f"DAY{n}", *sorted((SOURCE / f"DAY{n}").iterdir()))
