# dns-tracking

English README (this file) · [中文版](README.zh.md)

Long-term tracking of newly registered domains' DNS state (IP, NS, MX, AS,
country) sourced from [OpenINTEL Zonestream's][1] reactive measurement Avro
streams ([DarkDNS][2], IMC '24).

[1]: https://openintel.nl/data/zonestream/
[2]: https://arxiv.org/abs/2405.12010

## What this is

OpenINTEL publishes several public Kafka topics on
`kafka.zonestream.openintel.nl:9092` (anonymous, PLAINTEXT). We consume four
of them:

- `newly_registered_domains_measurements`   — ~221M msgs/day, Avro
- `newly_registered_fqdn_measurements`      — ~107M msgs/day, Avro
- `newly_issued_certificates_measurements`  —  ~82M msgs/day, Avro
- `certstream_domains`                      —  CT log → domain mapping, JSON

The three Avro topics carry raw per-query DNS measurement results.
`certstream_domains` carries the CT-log-entry → domain-list mapping that
ties cert events back to domains. All four feed into a single observation
stream we maintain here.

Sister project `zonestream-archive` archives the small upstream JSON topics
(`newly_registered_domain` etc); this repo handles the high-volume measurement
streams differently: stream-consume them on GitHub Actions (multi-Gbps
network) and aggregate per-record observations into compact Parquet files.

## What gets stored

One **Release per 12h window**, tagged `snap-YYYY-MM-DD-HH` where `HH ∈ {00, 12}`
marks the window end. Each shard of each topic uploads a single Parquet asset:

```
snap-2026-05-25-00/
  newly_registered_domains_measurements.shard-0.parquet  (~80 MB, dedup'd)
  newly_registered_domains_measurements.shard-1.parquet
  …
  newly_registered_fqdn_measurements.shard-0.parquet     (~30 MB)
  …
  newly_issued_certificates_measurements.shard-0.parquet (~200 MB)
  …
  certstream_domains.shard-0.parquet                     (~1-2 MB)
  certstream_domains.shard-1.parquet
```

All Parquet files use **zstd-3** compression and Parquet's default dictionary
encoding for string columns. Total per 12h window: roughly 1 GB across 20
shard files.

### Schema 1: Avro DNS topics — `consume_group.py` output

The three `*_measurements` topics share a single 16-column observation
schema. Each row is one unique `(kind, key)` tuple observed during the
window, with `first_ts` / `last_ts` / `n` aggregates rolling up the raw
~10-300 repeated DNS queries DarkDNS issues per (domain, IP) pair.

| col | type | meaning |
|---|---|---|
| `k` | string | record kind: `ip` / `ns` / `ns_ip` / `mx` (filter first for correctness) |
| `topic` | string | `domains` / `fqdn` / `certs` (short tag) |
| `d` | string | candidate domain (NULL when `k='ns_ip'`) |
| `s` | string | NS hostname (`k='ns'` or `'ns_ip'`) |
| `m` | string | MX hostname (`k='mx'`) |
| `q` | string | DNS qtype `A` or `AAAA` (`k='ip'` or `'ns_ip'`) |
| `ip` | string | IPv4/v6 address (`k='ip'` or `'ns_ip'`) |
| `a` | string | ASN as decimal string (OpenINTEL's native form) |
| `c` | string | ISO 3166-1 alpha-2 country code |
| `p` | string | IP prefix (CIDR) |
| `pr` | int64 | MX preference (`k='mx'`) |
| `tl` | int64 | TTL (response_ttl, seconds) |
| `fs` | int64 | first_ts (ms since epoch; earliest broker_ts within window) |
| `ls` | int64 | last_ts  (ms since epoch; latest) |
| `n`  | int64 | count of raw observations represented by this row |
| `rc` | int64 | DNS rcode (only set when non-zero) |

NULLs distinguish kind subsets — e.g., a `k='ns'` row has `s` set but `ip`/`q`/`a`/`c`/`p` NULL. Always filter by `k` first when querying.

#### kind derivation and NULL layout

`k` is not a broker-supplied field — `consume_group.py` derives it from
`query_type` and whether `qname == primary domain`:

| `query_type` | `qname == domain` | derived `k` | meaning |
|---|---|---|---|
| `A` / `AAAA` | yes | `ip` | IP the primary domain resolves to |
| `A` / `AAAA` | no | `ns_ip` | IP of an NS host returned by this measurement |
| `NS` | yes | `ns` | NS delegation for the primary domain |
| `MX` | yes | `mx` | MX record for the primary domain |

Dedup-key shape depends on kind (one output row per unique key per window):

- `ip`:    `(kind, topic_tag, domain, qtype, ip, rcode)`
- `ns_ip`: `(kind, topic_tag, ns_hostname, qtype, ip, rcode)` — `d` is NULL
  because the row hangs off an NS host, not a domain
- `ns`:    `(kind, topic_tag, domain, ns_hostname, rcode)`
- `mx`:    `(kind, topic_tag, domain, mx_hostname, mx_preference, rcode)`

Subsequent observations of the same key only update aggregates:
`fs = min(prev fs, ts)`, `ls = max(prev ls, ts)`, `n += 1`. So `n` reflects
**this 12h window only**, not DarkDNS's full 48h post-detection schedule.

Non-NULL columns per kind:

| kind | non-NULL columns |
|---|---|
| `ip` | `d, q, ip, a, c, p, tl, fs, ls, n` (+ non-zero `rc`) |
| `ns_ip` | `s, q, ip, a, c, p, tl, fs, ls, n` (**`d` is NULL**) |
| `ns` | `d, s, tl, fs, ls, n` |
| `mx` | `d, m, pr, tl, fs, ls, n` |

`a` / `c` / `p` (ASN / country / prefix) come pre-enriched from OpenINTEL's
upstream measurement pipeline — this repo does no GeoIP lookups, just
passes them through.

### Schema 2: `certstream_domains` — `consume_json.py` output

CT log entry → domain list mapping. One row per CT log entry.

| col | type | meaning |
|---|---|---|
| `certIndex` | int64 | per-CT-log entry index |
| `seen` | int64 | unix seconds when the CT entry was observed |
| `submission_timestamp` | int64 | unix seconds when cert was submitted to the CT log |
| `source` | string | CT log name (e.g. `Sectigo 'Tiger2026h2'`) |
| `updateType` | string | `X509LogEntry` or `PrecertLogEntry` |
| `fingerprint` | string | SHA1 hex `AA:BB:...` (unique per cert) |
| `domain_list` | list&lt;string&gt; | all domains in the cert (CN + SANs) |
| `sld_list` | list&lt;string&gt; | deduped second-level domains derived from `domain_list` |

Unknown fields (schema drift) are logged once with a `WARN` and dropped; the
shard's stats include `unknown_fields_seen` so we notice and update the
schema in `scripts/consume_json.py`.

### Cross-schema join key

The 4 topics tie together through:
- **`fingerprint`** — present in certstream_domains and in the Avro
  measurement records (as part of the original `MeasurementResult` `id`).
- **`certIndex`** — present in certstream_domains; also in the Avro record's
  `cert_index` field (when the measurement was CT-triggered).
- **`domain`** — `d` column in the Avro observations, member of `domain_list`
  / `sld_list` in certstream_domains.

The Avro `*_measurements` extraction here keeps the candidate domain
(`d` column) but not the per-record `cert_index`. To join back to specific
CT entries, look up by `domain` against certstream_domains.

## How it works

`consume.yml` runs at 00:30 and 12:30 UTC and on manual dispatch. Each
run captures the 12-hour Kafka window ending at 00:00 or 12:00 UTC. It
discovers every partition of the four configured topics and saves the
exact offset ranges in `capture-plan.json`.

| Topic | Format | Shards per Kafka partition | Current partitions |
|---|---|---:|---:|
| `newly_issued_certificates_measurements` | Avro DNS | 3 | 1 |
| `newly_registered_fqdn_measurements` | Avro DNS | 4 | 4 |
| `newly_registered_domains_measurements` | Avro DNS | 11 | 4 |
| `certstream_domains` | JSON | 2 | 1 |

The current topology uses 65 shards with up to 20 concurrent jobs.
Partition 0 keeps its original filenames. Other partitions extend the
same `<topic>.shard-<N>.parquet` numbering. The Parquet columns and
observation aggregation remain compatible with existing queries.

Every worker reads a fixed half-open offset interval. A missing offset,
decode error, or early exit fails the job before upload. The finalizer
checks all planned assets and writes `capture-complete.json` before
dispatching `parking-daily` with the exact snapshot tag. Once the daily
report has applied the cumulative seen state, it dispatches
`parking-archive` with that same tag.

The downloader waits for the completion marker on planned snapshots.
Earlier Releases retain their original layout. The monthly parking audit
lists missing windows and identifies inputs from the earlier layout.

### Why Parquet (and not gzipped JSONL)

Previously this repo wrote gzipped JSONL. We switched to Parquet zstd-3
because of measured wins on the same data:

| query | gunzip+grep | gunzip+python | duckdb+Parquet | speedup |
|---|---:|---:|---:|---:|
| point lookup (1 domain in 6 shards) | 4.5s | 111.6s | **0.36s** | 310× vs python |
| top-15 hosting ASNs (aggregation) | n/a | 112.2s | **0.26s** | 430× |
| NS lookup across 18 shards (~2 GB gz) | n/a | 464.9s (7m38s) | **0.35s** | **1300×** |

File size also dropped ~34% on the avro_dns topics. `certstream_domains`
saw a more modest 11% drop because most of its bytes are high-entropy
fingerprint hex that doesn't compress in any format — but the format
consistency makes cross-topic JOIN trivial (see "Querying" below).

### Auto-retry

`retry.yml` checks the latest due window every two hours. It resumes the
first unfinished stage and reuses the recorded offset ranges. Manual
dispatch accepts a UTC day and hour, and `dry_run=true` prints the
intended stage. Kafka can supply offsets still within its retention period.

### Rolling cleanup

`cleanup.yml` runs daily at **06:00 UTC** (between `retry.yml` and the
next `consume.yml`, so it never races a release mid-write). It lists
every tag matching `snap-YYYY-MM-DD-HH`, parses the embedded date, and
deletes any release whose date is older than **30 days** back — both the
GitHub Release (assets + page) and the underlying git tag
(`gh release delete --cleanup-tag`). Non-`snap-*` tags are left alone.
Manual dispatch accepts `keep_days` (default `30`) and `dry_run`
(default `false`) for previewing what would be deleted.

## Querying

We recommend [DuckDB](https://duckdb.org) — it reads Parquet natively,
including direct HTTP reads (`httpfs`), automatic multi-file globs, and
predicate pushdown that skips unrelated row groups.

### Single-window queries

```sql
-- Hosting ASN distribution across new domains observed in one window
duckdb -c "
SELECT a AS asn, COUNT(*) AS rows
FROM 'snap-2026-05-25-00/newly_registered_domains_measurements.shard-*.parquet'
WHERE k='ip'
GROUP BY a ORDER BY rows DESC LIMIT 15"

-- Domains with the most distinct IPs (IP-churn signal)
duckdb -c "
SELECT d AS domain, COUNT(DISTINCT ip) AS distinct_ips
FROM 'snap-2026-05-25-00/newly_registered_domains_measurements.shard-*.parquet'
WHERE k='ip' AND d IS NOT NULL
GROUP BY d ORDER BY distinct_ips DESC LIMIT 20"

-- Cross-topic join: find CT-log certificates issued for domains we measured
duckdb -c "
WITH cs AS (
  SELECT certIndex, source, fingerprint, unnest(domain_list) AS d
  FROM 'snap-2026-05-25-00/certstream_domains.shard-*.parquet'
)
SELECT cs.source, cs.fingerprint, ip.d, ip.ip, ip.a AS asn
FROM cs JOIN
  'snap-2026-05-25-00/newly_registered_domains_measurements.shard-*.parquet' ip
  ON ip.d = cs.d AND ip.k = 'ip'
WHERE ip.a = '13335'    -- Cloudflare
LIMIT 50"
```

### NS-centric analysis

NS delegation lives in two row kinds: `k='ns'` (domain `d` → NS hostname
`s`) and `k='ns_ip'` (NS hostname `s` → IP / AS / country). The examples
below all run against `newly_registered_domains_measurements`.

```sql
-- 1) Domains delegated to a specific NS hostname
duckdb -c "
SELECT d AS domain, fs, ls, n
FROM 'snap-2026-05-25-00/newly_registered_domains_measurements.shard-*.parquet'
WHERE k='ns' AND s='dns1.namecheaphosting.com'
ORDER BY fs"

-- 2) NS-cluster concentration (which NS clusters take in the most new domains)
--    NS hosts are usually paired (ns1/ns2/…); suffix match is more robust than equality.
duckdb -c "
SELECT s AS ns_host,
       COUNT(DISTINCT d) AS new_domains,
       SUM(n)            AS total_measurements,
       MIN(fs) AS first_ms, MAX(ls) AS last_ms
FROM 'snap-2026-05-25-00/newly_registered_domains_measurements.shard-*.parquet'
WHERE k='ns' AND ends_with(s, '.cloudflare.com')
GROUP BY s ORDER BY new_domains DESC"

-- 3) Reverse lookup by NS ASN — first gather NS hostnames via k='ns_ip',
--    then resolve them back through k='ns'
duckdb -c "
WITH ns_hosts AS (
  SELECT DISTINCT s AS ns_host
  FROM 'snap-2026-05-25-00/newly_registered_domains_measurements.shard-*.parquet'
  WHERE k='ns_ip' AND a='13335'   -- Cloudflare ASN
)
SELECT ns.d AS domain, ns.s AS ns_host, ns.fs, ns.ls, ns.n
FROM 'snap-2026-05-25-00/newly_registered_domains_measurements.shard-*.parquet' AS ns
JOIN ns_hosts ON ns.s = ns_hosts.ns_host
WHERE ns.k='ns'
ORDER BY ns.fs"

-- 4) NS → domains → hosting AS: which ASes host the domains served by a given NS.
--    Single NS but heavy AS concentration (especially same AS as the NS) →
--    classic abusive-hosting + bring-your-own-NS pattern.
duckdb -c "
WITH ns_doms AS (
  SELECT DISTINCT d
  FROM 'snap-2026-05-25-00/newly_registered_domains_measurements.shard-*.parquet'
  WHERE k='ns' AND s='ns1.suspicious-registrar.com'
)
SELECT ip.a AS asn, ip.c AS country,
       COUNT(DISTINCT ip.d)  AS domain_cnt,
       COUNT(DISTINCT ip.ip) AS distinct_ips
FROM 'snap-2026-05-25-00/newly_registered_domains_measurements.shard-*.parquet' AS ip
JOIN ns_doms USING (d)
WHERE ip.k='ip'
GROUP BY ip.a, ip.c ORDER BY domain_cnt DESC"

-- 5) NS-change detection: compare NS *sets* across two windows
--    (domains usually have 2+ NS — set comparison, not MIN/MAX)
duckdb -c "
WITH y AS (
  SELECT d, list_sort(array_agg(DISTINCT s)) AS ns_set
  FROM 'snap-2026-05-24-12/newly_registered_domains_measurements.shard-*.parquet'
  WHERE k='ns' GROUP BY d
), t AS (
  SELECT d, list_sort(array_agg(DISTINCT s)) AS ns_set
  FROM 'snap-2026-05-25-00/newly_registered_domains_measurements.shard-*.parquet'
  WHERE k='ns' GROUP BY d
)
SELECT y.d, y.ns_set AS prev_ns, t.ns_set AS now_ns
FROM y JOIN t USING (d)
WHERE y.ns_set != t.ns_set
LIMIT 50"
```

Notes:

- All three Avro topics emit `k='ns'` rows; pin the filename to
  `newly_registered_domains_measurements` (or filter `topic='domains'`)
  to look at newly-registered apex domains only. Union in `certs` to
  also pick up CT-triggered domains.
- A sudden burst of new domains on the same NS (small `last_ms - first_ms`,
  large `new_domains`) is a strong bulk-registration / DGA / abusive-registrar
  signal.
- ccTLD apex domains are essentially absent — see "Notes".

### Cross-day / longitudinal queries

```sql
-- Domains whose hosting AS changed between two windows
duckdb -c "
WITH y AS (
  SELECT d, MIN(a) AS asn FROM 'snap-2026-05-24-12/newly_registered_domains_measurements.shard-*.parquet'
  WHERE k='ip' GROUP BY d
), t AS (
  SELECT d, MIN(a) AS asn FROM 'snap-2026-05-25-00/newly_registered_domains_measurements.shard-*.parquet'
  WHERE k='ip' GROUP BY d
)
SELECT y.d, y.asn AS yesterday_asn, t.asn AS today_asn
FROM y JOIN t USING (d)
WHERE y.asn != t.asn
LIMIT 50"

-- Multi-window scan via glob (note: filename= adds a column with source path)
duckdb -c "
SELECT filename, d, ip, first_ts, n
FROM read_parquet('snap-2026-05-*/newly_registered_domains_measurements.shard-*.parquet', filename=true)
WHERE d = 'example.com' AND k = 'ip'
ORDER BY first_ts"
```

### Read directly from GitHub Releases (no download)

DuckDB's `httpfs` extension lets you query a release asset without
downloading it locally:

```sql
duckdb -c "
INSTALL httpfs; LOAD httpfs;
SELECT COUNT(*) FROM
  'https://github.com/wangmm001/dns-tracking/releases/download/snap-2026-05-25-00/newly_registered_domains_measurements.shard-0.parquet'
WHERE k='ip'"
```

### Mirror to a local archive

This repo only keeps the last 30 days of releases (see "Rolling cleanup"
above), so anything you want long-term — or hit repeatedly with heavy
queries — should be mirrored locally. `archive/download_releases.py` lays
the parquet assets out as a Hive-partitioned tree that DuckDB queries
without any per-file globs:

```
$ARCHIVE/topic=<topic>/date=YYYY-MM-DD/hour=HH/shard-<N>.parquet
```

No GitHub login required (anonymous REST API). Idempotent and gap-filling:
every run scans every `snap-YYYY-MM-DD-HH` release, compares against local
files by byte size, and downloads only what's missing. A single cron entry
is enough — missed runs auto-catch-up next tick. Downloads go through
`<file>.part` + atomic rename, so a crashed run never leaves a half-file
that looks complete.

```bash
export ARCHIVE=$HOME/dns-tracking-archive

# Full mirror (or incremental back-fill on subsequent runs)
python3 archive/download_releases.py

# Cold-start: spread the first ~weeks of history across several runs
python3 archive/download_releases.py --max-releases 2

# Restrict to one topic / time window
python3 archive/download_releases.py \
  --topic newly_registered_domains_measurements --since 2026-05-20
```

Companion `archive/archive.sql` registers DuckDB views (`observations`,
`samples`, `inventory`) over the archive so you can filter on
`topic` / `date` / `hour` as real columns:

```bash
duckdb dns.duckdb -init archive/archive.sql -c "
  SELECT topic, date, hour, count(*) AS rows
  FROM   observations
  GROUP  BY 1, 2, 3
  ORDER  BY date DESC, hour DESC, topic"
```

Crontab (hourly; missed runs are auto-caught up by the next tick):

```cron
17 * * * * ARCHIVE=$HOME/dns-tracking-archive /usr/bin/python3 \
  /path/to/dns-tracking/archive/download_releases.py \
  >> $HOME/dns-tracking-archive/_logs/cron.log 2>&1
```

Set `GH_TOKEN` (or `GITHUB_TOKEN`) to lift the anonymous 60 req/h API
rate limit to 5000 req/h — handy during a fresh bootstrap.

## Consume locally

For ad-hoc consumption without the GitHub Actions infrastructure:

```bash
# Bring up the Avro schema cache (one-time)
curl -sS http://schema.zonestream.openintel.nl/subjects/newly_registered_domains_measurements/versions/latest \
  | jq -r .schema > schemas/measurement_id_1.json

# Required Python deps
pip install fastavro confluent-kafka pyarrow

# Consume a shard of the domains topic over the last 1h
NOW=$(($(date +%s) * 1000))
python scripts/consume_group.py \
    --topic newly_registered_domains_measurements \
    --group local-test-$$ \
    --start-ms $((NOW - 3600000)) --end-ms $NOW \
    --shard-index 0 --shard-count 1 \
    --max-msgs 100000 \
    --out-obs /tmp/local.parquet

# Query it
duckdb -c "SELECT k, COUNT(*) FROM '/tmp/local.parquet' GROUP BY k"
```

`scripts/consume_json.py` works the same way for `certstream_domains`.

## Adapting / extending

- **Adjust shard counts** by editing `.github/shards.json`. Counts apply
  per Kafka partition. The workflow runs at most 20 jobs concurrently.
  Each GitHub-hosted job must finish within six hours.
- **Add a new Avro DNS topic** — add to `.github/shards.json` with
  `format: avro_dns`. Avro schema must be id=1 in the upstream registry
  (other ids would need a schema-cache change).
- **Add a new JSON topic** — add to `.github/shards.json` with
  `format: json`, then add a schema entry in
  `TOPIC_SCHEMAS` (top of `scripts/consume_json.py`). Field types are
  pyarrow types — strings, int64, `pa.list_(pa.string())` etc.
- **Schema drift on existing JSON topic** — observed unknown fields are
  WARN-logged once per shard and surface in `stats.unknown_fields_seen` in
  the job log. Bump `TOPIC_SCHEMAS` and re-run.

## Historical compatibility

Releases tagged before the Parquet switch (`snap-2026-05-23` and earlier)
contain `.jsonl.gz` files using the previous record-per-line JSON schema.
DuckDB can read both formats — `read_json('*.jsonl.gz')` and
`read_parquet('*.parquet')` — and `UNION` them in one query if needed.
No automatic backfill is performed; if you want consistent format
end-to-end, re-consume the desired window with the current scripts
(`workflow_dispatch` with `day`/`hour` inputs).

## Notes

- DarkDNS schedules ~288 measurement rounds per domain over 48 hours after
  CT detection, but in practice we observed **burst-scheduled** measurements
  (peaks at ~7h and ~37h post-detection, not literal 10-minute cron).
  The `n` column in observation records captures repeat counts for that
  window only, not the full 48h history.
- Built-in ASN + GeoIP enrichment is from OpenINTEL's measurement pipeline,
  not added by this repo — the `a` and `c` columns come straight from the
  Avro source.
- **ccTLDs are essentially absent** from the upstream data — OpenINTEL
  only sees domains under TLDs that publish via ICANN CZDS (essentially
  all gTLDs) plus `.ch` / `.li`. Major ccTLDs (`.de`, `.uk`, `.fr`, `.cn`,
  `.jp`, ...) won't appear. See sibling `zonestream-archive` README for
  details.
- The DarkDNS "measurement_node" field reveals all observations come from
  a single physical host (`enschede-01` at OpenINTEL's NL facility) with 16
  parallel worker processes — the "16 nodes" in the paper's wording refers
  to worker instances, not physically distributed vantage points. Don't use
  this data for geographic-bias / cloaking research.
