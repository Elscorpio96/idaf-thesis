import json
import sys
import tarfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "testbed"))

from collectors.bus import Bus  # noqa: E402
import run_batch  # noqa: E402


def test_publish_after_close_is_dropped(tmp_path):
    bus = Bus(tmp_path, t0=0.0)
    bus.publish("smart", {"node": "dn1"})
    stats = bus.close()
    bus.publish("smart", {"node": "dn1"})          # used to raise ValueError in the emulator thread
    assert stats["records"] == {"smart": 1}
    assert bus.late_drops == 1
    assert len((tmp_path / "smart.jsonl").read_text().splitlines()) == 1


def test_failed_attempt_is_archived(tmp_path):
    d = tmp_path / "runs" / "r1"
    d.mkdir(parents=True)
    (d / "run_meta.json").write_text(json.dumps({"injector_errors": [{"x": 1}]}))
    arch = tmp_path / "arch"
    arch.mkdir()
    run_batch.keep_failed(d, arch, "r1", 1, "output text")
    f = arch / "failed" / "r1.attempt1.tar.gz"
    with tarfile.open(f) as t:
        names = t.getnames()
    assert "r1.attempt1/run_meta.json" in names and "r1.attempt1/run_output.txt" in names


def test_test_set_runs_each_schedule_then_its_three_replays():
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "testbed"))
    import run_batch as b
    o = [p.stem for p in b.order(["test"])]
    assert len(o) == 48 and all(p.exists() for p in b.order(["test"]))
    assert o[:4] == ["test-dn3-low-01", "replay-hdfs_reactive-test-dn3-low-01",
                     "replay-checksum_only-test-dn3-low-01", "replay-idaf-test-dn3-low-01"]
