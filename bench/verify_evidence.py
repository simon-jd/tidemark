"""Verify archived measurements without starting a database or rewriting evidence."""

from argparse import ArgumentParser
from datetime import datetime, timedelta
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

import score
import supplement


def check_order(raw: Path, names):
    expected = {name + ext for name in names for ext in (".hdr", ".json")}
    actual = {p.name for p in raw.iterdir()}
    if actual != expected or len(expected) != 2 * len(names):
        raise ValueError(f"raw inventory mismatch: {sorted(expected ^ actual)}")
    end = None
    for name in names:
        path = raw / (name + ".json")
        if path.stat().st_size > 5_000_000:
            raise ValueError(f"oversized trial record: {name}")
        row = json.loads(path.read_text())
        start = datetime.fromisoformat(row["started_utc"].replace("Z", "+00:00"))
        if end is not None and start < end:
            raise ValueError(f"trial overlap or order changed at {name}")
        end = start + timedelta(milliseconds=row["warmup_ms"] + row["duration_ms"])


def identical(archive: Path, scratch: Path, paths):
    for name in paths:
        if (scratch / name).read_bytes() != (archive / name).read_bytes():
            raise ValueError(f"derived file differs from the archive: {name}")


def verify(root: Path, binary: Path):
    data = root.resolve() / "bench"
    engine = root.resolve() / "engine"
    raw = data / "raw"
    ls = subprocess.check_output([binary, "-list"], text=True)
    names = [line.split()[1] for line in ls.splitlines()]
    if len(names) != 240:
        raise ValueError("expected 240 trial names")
    check_order(raw, names)
    subprocess.run([binary, "-verify", "-out", raw], check=True)
    # Read original measurements through named links. Render into a new
    # temporary directory, keeping the checked-in archive read-only.
    with TemporaryDirectory(prefix="tm-evidence-") as tmp:
        scratch = Path(tmp)
        for source in [raw, data / "failover.json", data / "catchup.json", engine / "amplification"]:
            (scratch / source.name).symlink_to(source)
        score.report(scratch)
        supplement.recovery(scratch)
        supplement.engine(scratch)
        identical(data, scratch, ["README.md", "trials.csv", "throughput.svg", "latency.svg", "failover.md"])
        identical(engine, scratch, ["amplification.md"])
    print("Verified trial order, all histograms, reports, plots and recovery and engine records.")


if __name__ == "__main__":
    cli = ArgumentParser(description=__doc__)
    cli.add_argument("tmbench", type=Path)
    cli.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1] / "docs/evidence")
    args = cli.parse_args()
    verify(args.root, args.tmbench.resolve())
