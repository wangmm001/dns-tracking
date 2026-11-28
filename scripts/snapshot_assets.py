"""Read, validate and inventory the capture plan attached to a snapshot."""

import hashlib
import json
import subprocess
from pathlib import Path


PLAN = "capture-plan.json"
COMPLETE = "capture-complete.json"
STATE_APPLIED = "state-applied.json"


def release(repo, tag):
    result = subprocess.run(
        ["gh", "api", f"repos/{repo}/releases/tags/{tag}"],
        capture_output=True, text=True,
    )
    if result.returncode:
        if "(HTTP 404)" in result.stderr:
            return None
        raise RuntimeError(f"looking up {tag}: {result.stderr.strip()}")
    return json.loads(result.stdout)


def release_assets(repo, tag):
    info = release(repo, tag)
    if info is None:
        return None
    result = subprocess.check_output([
        "gh", "api", "--paginate", "--method", "GET",
        f"repos/{repo}/releases/{info['id']}/assets", "-f", "per_page=100",
        "--jq", ".[] | @json",
    ], text=True)
    assets = (json.loads(line) for line in result.splitlines())
    return {asset["name"]: asset for asset in assets if asset["state"] == "uploaded"}


def upload(repo, tag, file, label=None, replace=False):
    src = str(file)
    if label:
        src += f"#{label}"
    args = ["gh", "release", "upload", tag, src, "-R", repo]
    if replace:
        args.append("--clobber")
    subprocess.run(args, check=True)


def download_json(repo, tag, name):
    data = subprocess.check_output([
        "gh", "release", "download", tag, "-R", repo,
        "--pattern", name, "--output", "-",
    ], text=True)
    return json.loads(data)


def asset_name(item):
    return f"{item['topic']}.shard-{item['shard']}.parquet"


def plan_bytes(plan):
    return json.dumps(plan, sort_keys=True, separators=(",", ":")).encode()


def plan_label(plan):
    return "capture-v1:" + hashlib.sha256(plan_bytes(plan)).hexdigest()


def build_plan(tag, start_ms, end_ms, config, bounds):
    """Retain old partition-0 filenames and allocate a block to every new partition."""
    ranges = []
    for (topic, partition), (start, end) in sorted(bounds.items()):
        spec = config[topic]
        per_partition = spec["shards"]
        count = min(per_partition, max(1, end - start))
        for index in range(count):
            ranges.append({
                "topic": topic, "partition": partition, "format": spec["format"],
                "shard": partition * per_partition + index,
                "start": start + (end - start) * index // count,
                "end": start + (end - start) * (index + 1) // count,
            })
    plan = {"version": 1, "tag": tag, "start_ms": start_ms, "end_ms": end_ms, "ranges": ranges}
    validate_plan(plan, tag, config)
    return plan


def validate_plan(plan, tag, config):
    if plan["version"] != 1 or plan["tag"] != tag or plan["start_ms"] >= plan["end_ms"]:
        raise ValueError(f"invalid capture plan for {tag}")
    by_partition = {}
    for item in plan["ranges"]:
        spec = config.get(item["topic"])
        p, s = item["partition"], item["shard"]
        start, end = item["start"], item["end"]
        if (spec is None or item["format"] != spec["format"]
                or any(type(n) is not int or n < 0 for n in (p, s, start, end))
                or not p * spec["shards"] <= s < (p + 1) * spec["shards"]
                or start > end):
            raise ValueError(f"invalid planned shard: {item}")
        by_partition.setdefault((item["topic"], p), []).append(item)
    if {topic for topic, _ in by_partition} != set(config):
        raise ValueError("capture plan does not cover all configured topics")
    for topic in config:
        ids = sorted(p for t, p in by_partition if t == topic)
        if ids != list(range(len(ids))):
            raise ValueError(f"capture plan has missing partition IDs for {topic}")
    for (topic, p), items in by_partition.items():
        ordered = sorted(items, key=lambda item: item["shard"])
        base = p * config[topic]["shards"]
        count = len(ordered)
        if ([it["shard"] for it in ordered] != list(range(base, base + count))
                or any(a["end"] != b["start"] for a, b in zip(ordered, ordered[1:]))
                or (count > 1 and any(it["start"] == it["end"] for it in ordered))):
            raise ValueError(f"capture plan has a gap or overlap in {topic}[{p}]")


def load_plan(repo, tag, assets, config):
    if PLAN not in assets:
        return None
    plan = download_json(repo, tag, PLAN)
    validate_plan(plan, tag, config)
    return plan


def missing_shards(plan, assets):
    label = plan_label(plan)
    return [
        item for item in plan["ranges"]
        if assets.get(asset_name(item), {}).get("label") != label
        or not assets.get(asset_name(item), {}).get("digest")
    ]


def legacy_shards(config, topic):
    return [f"{topic}.shard-{i}.parquet" for i in range(config[topic]["shards"])]


def urls_for_names(repo, tag, names):
    return [f"https://github.com/{repo}/releases/download/{tag}/{name}" for name in names]


class IncompleteSnapshot(RuntimeError):
    """The upstream release is absent or lacks verified shards."""


def snapshot_urls(repo, tag, config_path, topics=None, allow_incomplete=False):
    config = json.loads(Path(config_path).read_text())
    selected = tuple(config) if topics is None else topics
    assets = release_assets(repo, tag)
    if assets is None:
        raise IncompleteSnapshot(f"{tag}: release is absent")
    plan = load_plan(repo, tag, assets, config)
    if plan is None:
        if COMPLETE in assets:
            raise IncompleteSnapshot(f"{tag}: completion marker without a capture plan")
        names = {topic: legacy_shards(config, topic) for topic in selected}
        missing = [name for expected in names.values() for name in expected if name not in assets]
    else:
        missing = [asset_name(item) for item in missing_shards(plan, assets)]
        names = {topic: [asset_name(it) for it in plan["ranges"] if it["topic"] == topic]
                 for topic in selected}
        if assets.get(COMPLETE, {}).get("label") != plan_label(plan) and not allow_incomplete:
            raise IncompleteSnapshot(f"{tag}: capture has no matching completion marker ({len(missing)} missing shards)")
    if missing and not allow_incomplete:
        raise IncompleteSnapshot(f"{tag}: {len(missing)} missing shards: {', '.join(missing[:5])}")
    if allow_incomplete:
        names = {topic: [name for name in expected if name in assets and name not in missing]
                 for topic, expected in names.items()}
    if any(not expected for expected in names.values()):
        raise IncompleteSnapshot(f"{tag}: at least one required topic has no readable shards")
    return ({topic: urls_for_names(repo, tag, expected) for topic, expected in names.items()},
            plan is None)
