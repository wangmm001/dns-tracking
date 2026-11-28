"""Plan, resume and verify a Release-backed Kafka snapshot."""

import argparse
import json
import os
import subprocess
import time
from pathlib import Path

from scripts.snapshot_assets import (
    COMPLETE, PLAN, asset_name, build_plan, load_plan, missing_shards,
    plan_bytes, plan_label, release_assets, upload,
)


def kafka_plan(tag, start_ms, end_ms, config):
    from confluent_kafka import KafkaException
    from scripts.kafka_offsets import open_with_retry, partition_window

    def resolve(client):
        meta = client.list_topics(timeout=30)
        bounds = {}
        for topic in config:
            info = meta.topics.get(topic)
            if info is None or not info.partitions:
                raise RuntimeError(f"Kafka returned no partitions for {topic}")
            if info.error:
                raise KafkaException(info.error)
            for p, detail in sorted(info.partitions.items()):
                if detail.error:
                    raise KafkaException(detail.error)
                bounds[topic, p] = partition_window(client, topic, p, start_ms, end_ms)
        return build_plan(tag, start_ms, end_ms, config, bounds)

    settings = {
        "bootstrap.servers": "kafka.zonestream.openintel.nl:9092",
        "broker.address.family": "v4",
        "group.id": "gha-dns-tracking-snapshot-plan",
        "enable.auto.commit": False, "enable.auto.offset.store": False,
        "auto.offset.reset": "error", "allow.auto.create.topics": False,
    }
    client, plan = open_with_retry(settings, resolve, tag)
    client.close()
    return plan


def set_outputs(**outputs):
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as stream:
        for key, value in outputs.items():
            print(f"{key}={value}", file=stream)


def plan_run(args, cfg):
    if args.end_ms > int(time.time() * 1000):
        raise ValueError(f"{args.tag}: snapshot window has not ended")
    if not args.smoke and args.max_msgs:
        raise ValueError("max_msgs is for smoke runs only")
    # A smoke run exercises real Kafka partitions and never publishes a Release.
    assets = None if args.smoke else release_assets(args.repo, args.tag)
    plan = load_plan(args.repo, args.tag, assets or {}, cfg)
    if plan is None:
        plan = kafka_plan(args.tag, args.start_ms, args.end_ms, cfg)
        if not args.smoke:
            path = Path(os.environ["RUNNER_TEMP"]) / PLAN
            path.write_bytes(plan_bytes(plan))
            if assets is None:
                subprocess.run([
                    "gh", "release", "create", args.tag, str(path), "-R", args.repo,
                    "--title", f"DNS tracking {args.tag.removeprefix('snap-')} UTC",
                    "--notes", "Kafka capture plan. Wait for capture-complete.json before using this snapshot.",
                ], check=True)
            else:
                upload(args.repo, args.tag, path)
    if (plan["start_ms"], plan["end_ms"]) != (args.start_ms, args.end_ms):
        raise ValueError(f"{args.tag}: existing capture plan has different window boundaries")
    jobs = missing_shards(plan, assets or {})
    if args.targets:
        selected = {(entry["topic"], int(entry["shard"])) for entry in json.loads(args.targets)}
        expected = {(entry["topic"], entry["shard"]) for entry in plan["ranges"]}
        if selected - expected:
            raise ValueError(f"unknown capture target(s): {sorted(selected - expected)}")
        jobs = [entry for entry in jobs if (entry["topic"], entry["shard"]) in selected]
    if args.smoke:
        seen = set()
        subset = []
        for job in jobs:
            key = job["topic"], job["partition"]
            if key not in seen:
                seen.add(key)
                count = args.max_msgs or 256
                subset.append({**job, "end": min(job["end"], job["start"] + count)})
        jobs = subset
    counts = {topic: max(it["shard"] for it in plan["ranges"] if it["topic"] == topic) + 1
              for topic in cfg}
    jobs = [{**job, "shard_count": counts[job["topic"]]} for job in jobs]
    partition_counts = {t: len({it["partition"] for it in plan["ranges"] if it["topic"] == t}) for t in cfg}
    print(f"{args.tag}: {partition_counts}; {len(plan['ranges'])} planned shards, {len(jobs)} queued")
    set_outputs(matrix=json.dumps({"include": jobs}, separators=(",", ":")),
                has_jobs="true" if jobs else "false", label=plan_label(plan))


def finish(args, cfg):
    assets = release_assets(args.repo, args.tag)
    plan = load_plan(args.repo, args.tag, assets or {}, cfg)
    if plan is None:
        raise RuntimeError(f"{args.tag}: capture plan is missing")
    missing = missing_shards(plan, assets)
    if missing:
        raise RuntimeError(f"{args.tag}: missing verified shards: {', '.join(map(asset_name, missing))}")
    label = plan_label(plan)
    if assets.get(COMPLETE, {}).get("label") != label:
        path = Path(os.environ["RUNNER_TEMP"]) / COMPLETE
        data = {
            "tag": args.tag, "plan": label, "start_ms": plan["start_ms"], "end_ms": plan["end_ms"],
            "assets": {asset_name(item): assets[asset_name(item)]["digest"] for item in plan["ranges"]},
        }
        path.write_text(json.dumps(data, indent=2) + "\n")
        upload(args.repo, args.tag, path, label, replace=COMPLETE in assets)
    print(f"{args.tag}: all {len(plan['ranges'])} shards verified")
    return plan


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("plan", "finish"))
    parser.add_argument("--repo", required=True)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--config", default=".github/shards.json")
    parser.add_argument("--start-ms", type=int)
    parser.add_argument("--end-ms", type=int)
    parser.add_argument("--targets", default="")
    parser.add_argument("--max-msgs", type=int, default=0)
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    cfg = json.loads(Path(args.config).read_text())
    if args.mode == "plan":
        plan_run(args, cfg)
    else:
        finish(args, cfg)


if __name__ == "__main__":
    main()
