#!/usr/bin/env python3
# scripts/parking_delta.py
"""Per-snap parking-NS delta producer.

Reads one snap-YYYY-MM-DD-HH release, filters across 3 Avro topics for
NS records whose hostname matches a configured ns_suffix, anti-joins
against the cumulative seen-YYYY.parquet state, LEFT JOINs CT signal,
and writes one delta.{provider}.parquet + .jsonl per provider plus a
manifest.json.

See docs/specs/2026-05-29-parking-tracking-design.md.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from scripts.parking_common import (
    REPO_DEFAULT, gh_download_asset, gh_upload_assets, load_providers, parse_snap_tag, shard_urls,
)

from scripts.snapshot_assets import STATE_APPLIED, download_json, release_assets, snapshot_urls, upload


def build_today_ns_sql(snap_tag: str, shards_config: str, repo: str,
                       active_providers: list, urls=None) -> str:
    """Return a SQL block that produces a `today_ns` temp table.

    Columns: provider, domain, ns_set, source_topics, first_ms, last_ms,
    observations.
    """
    urls = urls or shard_urls(snap_tag, shards_config, repo)
    avro_topics = [
        "newly_registered_domains_measurements",
        "newly_registered_fqdn_measurements",
        "newly_issued_certificates_measurements",
    ]
    all_urls = [u for t in avro_topics for u in urls[t]]
    url_list_sql = ",\n    ".join(f"'{u}'" for u in all_urls)

    union_blocks = []
    for prov in active_providers:
        for suf in prov.ns_suffix:
            union_blocks.append(
                f"SELECT '{prov.name}' AS provider, topic, d, s, fs, ls, n "
                f"FROM src WHERE k='ns' AND s IS NOT NULL "
                f"AND d IS NOT NULL AND ends_with(s, '{suf}')"
            )
    union_sql = "\n  UNION ALL\n  ".join(union_blocks)

    return f"""
CREATE OR REPLACE TEMP TABLE today_ns AS
WITH src AS (
  SELECT * FROM read_parquet([
    {url_list_sql}
  ])
),
matched AS (
  {union_sql}
)
SELECT provider,
       d AS domain,
       list_sort(array_agg(DISTINCT s))     AS ns_set,
       list_sort(array_agg(DISTINCT topic)) AS source_topics,
       MIN(fs) AS first_ms,
       MAX(ls) AS last_ms,
       SUM(n)  AS observations
FROM matched
GROUP BY provider, d;
"""


def build_export_sql(workdir: Path, active_providers: list) -> str:
    """Generate one COPY TO parquet + one COPY TO jsonl per provider."""
    blocks = []
    for prov in active_providers:
        blocks.append(f"""
COPY (
  SELECT * FROM today_new_ct WHERE provider = '{prov.name}'
) TO '{workdir}/delta.{prov.name}.parquet'
  (FORMAT 'parquet', COMPRESSION 'zstd');

COPY (
  SELECT * FROM today_new_ct WHERE provider = '{prov.name}'
) TO '{workdir}/delta.{prov.name}.jsonl'
  (FORMAT 'json');
""")
    return "\n".join(blocks)


def write_manifest(workdir: Path, snap_tag: str, runtime_s: float,
                   config_version: int,
                   counts: dict[str, int],
                   ct_counts: dict[str, int]) -> Path:
    manifest = workdir / "manifest.json"
    obj = {
        "snap_tag":       snap_tag,
        "config_version": config_version,
        "runtime_s":      round(runtime_s, 1),
        "run_id":         os.environ.get("GITHUB_RUN_URL", ""),
        "providers": [
            {"name": name,
             "new_domains":     counts[name],
             "ct_signal_count": ct_counts.get(name, 0)}
            for name in sorted(counts, key=lambda n: -counts[n])
        ],
    }
    manifest.write_text(json.dumps(obj, indent=2))
    return manifest


def build_seen_write_sql(snap_tag: str, existing_seen: list[Path], out_path: Path) -> str:
    """Merge today_new_ct into existing seen-YYYY.parquet (if any) and write
    the merged result to out_path."""
    base = (
        f"SELECT provider, domain, '{snap_tag}' AS first_snap, first_ms "
        f"FROM today_new_ct"
    )
    if existing_seen:
        files = ", ".join(f"'{path}'" for path in existing_seen)
        union = (
            "SELECT provider, domain, first_snap, first_ms "
            f"FROM read_parquet([{files}], union_by_name=true)"
        )
        merged = f"({base})\nUNION ALL\n({union})"
    else:
        merged = f"({base})"
    return f"""
CREATE OR REPLACE TEMP TABLE merged AS
SELECT provider, domain,
       arg_min(first_snap, first_ms) AS first_snap,
       MIN(first_ms)                 AS first_ms
FROM (
{merged}
) GROUP BY provider, domain;

COPY (SELECT * FROM merged ORDER BY provider, domain)
TO '{out_path}' (FORMAT 'parquet', COMPRESSION 'zstd');
"""


def build_ct_signal_sql(snap_tag: str, shards_config: str, repo: str, urls=None) -> str:
    """Add ct_sources and ct_fingerprints to today_new via apex-level
    LEFT JOIN with certstream_domains in the same snap.

    apex_of() heuristic in SQL: take last 2 dot-labels of the lowercased
    domain (matches .com/.net/.io etc; misses .co.uk-style ccTLD2LDs, which
    are absent from upstream data anyway).
    """
    ct_urls = (urls or shard_urls(snap_tag, shards_config, repo))["certstream_domains"]
    url_list_sql = ",\n    ".join(f"'{u}'" for u in ct_urls)
    return f"""
CREATE OR REPLACE TEMP TABLE ct_unnest AS
WITH cs AS (
  SELECT source, fingerprint, lower(rtrim(unnest(domain_list), '.')) AS raw_d
  FROM read_parquet([
    {url_list_sql}
  ])
  WHERE domain_list IS NOT NULL
)
SELECT apex, source, fingerprint
FROM (
  SELECT array_to_string(list_slice(string_split(raw_d, '.'), -2, -1), '.') AS apex,
         source, fingerprint
  FROM cs
  WHERE raw_d <> ''
) c
SEMI JOIN (SELECT DISTINCT domain FROM today_new) t ON c.apex = t.domain;

CREATE OR REPLACE TEMP TABLE today_new_ct AS
SELECT
  t.provider, t.domain, t.ns_set, t.source_topics,
  t.first_ms, t.last_ms, t.observations,
  list_sort(array_agg(DISTINCT c.source)      FILTER (WHERE c.source      IS NOT NULL)) AS ct_sources,
  list_sort(array_agg(DISTINCT c.fingerprint) FILTER (WHERE c.fingerprint IS NOT NULL)) AS ct_fingerprints
FROM today_new t
LEFT JOIN ct_unnest c ON c.apex = t.domain
GROUP BY t.provider, t.domain, t.ns_set, t.source_topics,
         t.first_ms, t.last_ms, t.observations;
"""


def download_seen_years(state_release: str, repo: str, dest: Path,
                        dry_run: bool) -> list[Path]:
    """Download all seen-YYYY.parquet assets from the state release.
    Returns local paths (possibly empty). Bootstrap empty if release missing."""
    if dry_run:
        return []
    from scripts.parking_common import gh_release_assets, gh_download_asset
    have = gh_release_assets(state_release, repo)
    matching = sorted(n for n in have if re.fullmatch(r"seen-\d{4}(?:\.pending-\d{4}-\d{2}-\d{2}-(?:00|12))?\.parquet", n))
    out: list[Path] = []
    for name in matching:
        path = Path(gh_download_asset(state_release, name, str(dest), repo))
        out.append(path)
    return out


def build_anti_join_sql(seen_paths: list[Path]) -> str:
    """Replace today_ns with a copy excluding (provider, domain) pairs already in seen."""
    if not seen_paths:
        return (
            "CREATE OR REPLACE TEMP TABLE today_new AS "
            "SELECT * FROM today_ns;"
        )
    seen_list = ", ".join(f"'{p}'" for p in seen_paths)
    return f"""
CREATE OR REPLACE TEMP TABLE seen AS
SELECT provider, domain FROM read_parquet([{seen_list}], union_by_name=true);

CREATE OR REPLACE TEMP TABLE today_new AS
SELECT t.* FROM today_ns t
ANTI JOIN seen USING (provider, domain);
"""


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("snap_tag", help="snap-YYYY-MM-DD-HH")
    p.add_argument("--config",       default=".github/parking_providers.json")
    p.add_argument("--shards-config", default=".github/shards.json")
    p.add_argument("--repo",         default=REPO_DEFAULT)
    p.add_argument("--state-release", default="parking-state")
    p.add_argument("--delta-release-prefix", default="parking-DAY-")
    p.add_argument("--workdir",      default=None,
                   help="Working dir; defaults to a tempdir")
    p.add_argument("--dry-run", action="store_true",
                   help="Skip state download and all uploads; outputs go to --workdir")
    p.add_argument("--force-incomplete", action="store_true",
                   help="Preview available shards during a dry run")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.force_incomplete and not args.dry_run:
        raise ValueError("--force-incomplete requires --dry-run")
    date, hour = parse_snap_tag(args.snap_tag)
    print(f"snap_tag={args.snap_tag} date={date} hour={hour}", file=sys.stderr)

    # tempdir is intentionally not cleaned up — GH Actions runner clears
    # $RUNNER_TEMP on job exit; local dev can inspect outputs by hand.
    workdir = Path(args.workdir or tempfile.mkdtemp(prefix="parking-delta-"))
    workdir.mkdir(parents=True, exist_ok=True)
    print(f"workdir={workdir} dry_run={args.dry_run}", file=sys.stderr)

    providers = load_providers(args.config)
    active = [p for p in providers if p.active]
    print(f"providers: {len(active)} active / {len(providers)} total",
          file=sys.stderr)

    delta_tag = f"{args.delta_release_prefix}{args.snap_tag.removeprefix('snap-')}"
    published = {} if args.dry_run else (release_assets(args.repo, delta_tag) or {})
    if STATE_APPLIED in published:
        print(f"{delta_tag}: already published and applied to seen state", file=sys.stderr)
        return 0

    seen_dir = workdir / "seen"
    seen_dir.mkdir(exist_ok=True)
    seen_paths = download_seen_years(args.state_release, args.repo, seen_dir, args.dry_run)
    year = date[:4]
    existing = [path for path in seen_paths if path.name.startswith(f"seen-{year}.")]
    final = workdir / f"seen-{year}.parquet"
    env_sql = (
        "INSTALL httpfs; LOAD httpfs;\n"
        "SET memory_limit='6GB';\n"
        "SET enable_progress_bar=false;\n"
    )
    manifest = workdir / "manifest.json"
    sql_file = workdir / "delta.sql"

    if "manifest.json" in published:
        # A previous run published the delta but did not finish applying seen state.
        # Reuse that delta so retries cannot replace it with an empty anti-join.
        saved = download_json(args.repo, delta_tag, "manifest.json")
        if saved["snap_tag"] != args.snap_tag:
            raise RuntimeError(f"{delta_tag}: wrong snap_tag in published manifest")
        names = [f"delta.{p['name']}.parquet" for p in saved["providers"]]
        if not names or any(n not in published for n in names):
            raise RuntimeError(f"{delta_tag}: published delta is missing provider files")
        files = [gh_download_asset(delta_tag, n, str(workdir), args.repo) for n in names]
        parquet = ", ".join(f"'{file}'" for file in files)
        sql_file.write_text(
            env_sql + f"CREATE TEMP TABLE today_new_ct AS SELECT * FROM read_parquet([{parquet}]);\n"
            + build_seen_write_sql(args.snap_tag, existing, final)
        )
        with sql_file.open() as stream:
            subprocess.run(["duckdb"], stdin=stream, check=True)
    else:
        urls, legacy = snapshot_urls(args.repo, args.snap_tag, args.shards_config,
                                     allow_incomplete=args.force_incomplete)
        print(f"{args.snap_tag}: {sum(map(len, urls.values()))} input shards; legacy={legacy}", file=sys.stderr)
        today_ns_sql = build_today_ns_sql(args.snap_tag, args.shards_config, args.repo, active, urls)
        anti_join_sql = build_anti_join_sql(seen_paths)
        ct_sql = build_ct_signal_sql(args.snap_tag, args.shards_config, args.repo, urls)
        counts_file = workdir / "counts.csv"
        counts_sql = f"""
COPY (
  SELECT provider,
         COUNT(*) AS new_today,
         COUNT(*) FILTER (WHERE ct_sources IS NOT NULL AND len(ct_sources) > 0) AS with_ct
  FROM today_new_ct GROUP BY provider
) TO '{counts_file}' (HEADER, FORMAT 'csv');
"""
        sql = env_sql + today_ns_sql + anti_join_sql + ct_sql + build_export_sql(workdir, active) + counts_sql
        if not args.dry_run:
            sql += build_seen_write_sql(args.snap_tag, existing, final)
        sql_file.write_text(sql)
        t0 = time.monotonic()
        with sql_file.open() as stream:
            subprocess.run(["duckdb"], stdin=stream, check=True)

        counts = {p.name: 0 for p in active}
        ct_counts = {p.name: 0 for p in active}
        with counts_file.open() as stream:
            for row in csv.DictReader(stream):
                counts[row["provider"]] = int(row["new_today"])
                ct_counts[row["provider"]] = int(row["with_ct"])
        cfg_version = json.load(open(args.config))["version"]
        manifest = write_manifest(workdir, args.snap_tag, time.monotonic() - t0, cfg_version, counts, ct_counts)
        if args.dry_run:
            print(f"DRY RUN: outputs in {workdir}", file=sys.stderr)
            return 0

        delta_files = sorted(workdir.glob("delta.*.parquet")) + sorted(workdir.glob("delta.*.jsonl"))
        gh_upload_assets(delta_tag, [str(p) for p in delta_files], args.repo,
                         title=f"Parking delta {args.snap_tag.removeprefix('snap-')}")
        # Attach the manifest only after all of the reusable delta files exist.
        upload(args.repo, delta_tag, manifest)

    # Keep a recoverable copy until GitHub has accepted replacement of the
    # conventional seen file. A failed --clobber cannot erase all seen state.
    suffix = args.snap_tag.removeprefix("snap-")
    pending = final.with_name(f"seen-{year}.pending-{suffix}.parquet")
    state = release_assets(args.repo, args.state_release) or {}
    if pending.name not in state:
        pending.hardlink_to(final)
        gh_upload_assets(args.state_release, [str(pending)], args.repo, title="Parking-NS seen state")
    gh_upload_assets(args.state_release, [str(final)], args.repo, title="Parking-NS seen state")
    marker = workdir / STATE_APPLIED
    marker.write_text(json.dumps({"snap_tag": args.snap_tag, "state": final.name}) + "\n")
    upload(args.repo, delta_tag, marker)
    # Pending leftovers are safe inputs if removal fails or the runner stops.
    subprocess.run(["gh", "release", "delete-asset", args.state_release, pending.name,
                    "-R", args.repo, "--yes"], check=False)
    print(f"{delta_tag}: delta published and seen state applied", file=sys.stderr)
    return 0

if __name__ == "__main__":
    sys.exit(main())
