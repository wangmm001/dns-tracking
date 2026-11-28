from copy import deepcopy
from types import SimpleNamespace

import pytest

from scripts import snapshot_assets as assets, snapshot_capture, snapshot_retry


TAG = "snap-2026-11-28-12"
CONFIG = {"dns": {"shards": 3, "format": "avro_dns"}}


@pytest.fixture
def plan():
    return assets.build_plan(TAG, 10, 20, CONFIG, {
        ("dns", 0): (100, 109),
        ("dns", 1): (500, 510),
        ("dns", 2): (600, 600),
    })


def test_plan_covers_offsets_on_every_partition_and_preserves_filenames(plan):
    assert [(r["partition"], r["shard"], r["start"], r["end"]) for r in plan["ranges"]] == [
        (0, 0, 100, 103), (0, 1, 103, 106), (0, 2, 106, 109),
        (1, 3, 500, 503), (1, 4, 503, 506), (1, 5, 506, 510),
        (2, 6, 600, 600),
    ]
    broken = deepcopy(plan)
    broken["ranges"][4]["start"] += 1
    with pytest.raises(ValueError, match="gap or overlap"):
        assets.validate_plan(broken, TAG, CONFIG)


def test_verified_matrix_uses_the_persisted_plan_label(plan, monkeypatch):
    existing = {assets.PLAN: {}, "dns.shard-0.parquet": {"digest": "old-digest"}}
    output = {}
    monkeypatch.setattr(snapshot_capture, "release_assets", lambda *a: existing)
    monkeypatch.setattr(snapshot_capture, "load_plan", lambda *a: plan)
    monkeypatch.setattr(snapshot_capture, "set_outputs", lambda **v: output.update(v))
    label = assets.plan_label(plan)
    snapshot_capture.plan_run(SimpleNamespace(
        end_ms=20, start_ms=10, tag=TAG, repo="owner/repo",
        smoke=False, max_msgs=0, targets="",
    ), CONFIG)
    assert output["label"] == assets.plan_label(plan) == label
    assert "dns" in output["matrix"] and output["has_jobs"] == "true"
    assert assets.missing_shards(plan, existing) == plan["ranges"]


def test_partial_release_cannot_trigger_parking(plan, monkeypatch, tmp_path):
    cfg = tmp_path / "config.json"
    cfg.write_text('{"dns":{"shards":3,"format":"avro_dns"}}')
    label = assets.plan_label(plan)
    present = {assets.PLAN: {}}
    present.update({assets.asset_name(it): {"label": label, "digest": "sha256:ok"} for it in plan["ranges"]})
    monkeypatch.setattr(assets, "release_assets", lambda *a: present)
    monkeypatch.setattr(assets, "load_plan", lambda *a: plan)
    with pytest.raises(assets.IncompleteSnapshot, match="completion marker"):
        assets.snapshot_urls("owner/repo", TAG, cfg)
    present[assets.COMPLETE] = {"label": label}
    urls, legacy = assets.snapshot_urls("owner/repo", TAG, cfg)
    assert not legacy and len(urls["dns"]) == 7
    present["dns.shard-4.parquet"]["label"] = "wrong-capture"
    with pytest.raises(assets.IncompleteSnapshot, match="dns.shard-4.parquet"):
        assets.snapshot_urls("owner/repo", TAG, cfg)


def test_retry_selects_same_snapshots_unfinished_stage(plan, monkeypatch):
    label = assets.plan_label(plan)
    parked = {}
    captured = {assets.PLAN: {}}
    monkeypatch.setattr(snapshot_retry, "release_assets", lambda _, tag: captured if tag == TAG else parked)
    monkeypatch.setattr(snapshot_retry, "load_plan", lambda *a: plan)
    assert snapshot_retry.next_stage("owner/repo", TAG, CONFIG)[0] == "consume.yml"
    captured[assets.COMPLETE] = {"label": label}
    captured.update({assets.asset_name(it): {"label": label, "digest": "sha256:ok"} for it in plan["ranges"]})
    assert snapshot_retry.next_stage("owner/repo", TAG, CONFIG)[0] == "parking_daily.yml"
    parked[assets.STATE_APPLIED] = {}
    parked[snapshot_retry.ARCHIVE_SUMMARY] = {}
    monkeypatch.setattr(snapshot_retry, "download_json", lambda *a: {"complete": False})
    assert snapshot_retry.next_stage("owner/repo", TAG, CONFIG)[0] == "parking_archive.yml"
    monkeypatch.setattr(snapshot_retry, "download_json", lambda *a: {"complete": True})
    assert snapshot_retry.next_stage("owner/repo", TAG, CONFIG)[0] is None
