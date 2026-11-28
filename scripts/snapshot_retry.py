"""Resume the first unfinished stage of a DNS snapshot."""

import argparse
import json
import subprocess
from pathlib import Path

from scripts.snapshot_assets import COMPLETE, STATE_APPLIED, download_json, load_plan, missing_shards, plan_label, release_assets
from scripts.parking_common import parse_snap_tag


ARCHIVE_SUMMARY = "archive.parkingcrew.summary.json"


def next_stage(repo, tag, config):
    assets = release_assets(repo, tag) or {}
    plan = load_plan(repo, tag, assets, config)
    if plan is None:
        return "consume.yml", "no Kafka capture plan"
    missing = missing_shards(plan, assets)
    if missing or assets.get(COMPLETE, {}).get("label") != plan_label(plan):
        return "consume.yml", f"{len(missing)} verified shards missing or publication not finalized"
    parking_tag = f"parking-DAY-{tag.removeprefix('snap-')}"
    parking = release_assets(repo, parking_tag) or {}
    if STATE_APPLIED not in parking:
        return "parking_daily.yml", "parking report or cumulative state not finalized"
    if ARCHIVE_SUMMARY not in parking or not download_json(repo, parking_tag, ARCHIVE_SUMMARY).get("complete"):
        return "parking_archive.yml", "parking archive has pending submissions"
    return None, "capture, parking state, and archive are complete"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag")
    parser.add_argument("--repo", required=True)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    day, hour = parse_snap_tag(args.tag)
    config = json.loads(Path(".github/shards.json").read_text())
    action, reason = next_stage(args.repo, args.tag, config)
    print(f"{args.tag}: {reason}")
    if action is None:
        return
    if args.dry_run:
        print(f"Would dispatch {action}")
        return
    runs = json.loads(subprocess.check_output([
        "gh", "run", "list", "-R", args.repo, "--workflow", action,
        "--limit", "30", "--json", "status,headBranch",
    ]))
    if any(r["status"] != "completed" and r["headBranch"] == "main" for r in runs):
        print(f"{action} already has a running or queued main-branch run")
        return
    inputs = ["-f", f"day={day}", "-f", f"hour={hour}"] if action == "consume.yml" else ["-f", f"snap_tag={args.tag}"]
    subprocess.run(["gh", "workflow", "run", action, "-R", args.repo, *inputs], check=True)
    print(f"Dispatched {action} for {args.tag}")


if __name__ == "__main__":
    main()
