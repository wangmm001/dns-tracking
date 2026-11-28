# dns-tracking

[English README](README.md) · 中文版（本文档）

长期跟踪新注册域名的 DNS 状态（IP / NS / MX / AS / 国家），数据源自
[OpenINTEL Zonestream][1] 的反应式测量 Avro 流（[DarkDNS][2], IMC '24）。

[1]: https://openintel.nl/data/zonestream/
[2]: https://arxiv.org/abs/2405.12010

## 这是什么

OpenINTEL 在 `kafka.zonestream.openintel.nl:9092`（匿名 PLAINTEXT 公共 broker）
发布若干 topic，我们消费其中 4 个：

- `newly_registered_domains_measurements`   — ~221M 消息/天，Avro
- `newly_registered_fqdn_measurements`      — ~107M 消息/天，Avro
- `newly_issued_certificates_measurements`  —  ~82M 消息/天，Avro
- `certstream_domains`                      — CT log → 域名映射，JSON

3 个 Avro topic 承载每次 DNS 主动测量的原始结果；`certstream_domains`
承载 CT log entry → 域名清单的映射，把 cert 事件跟域名关联起来。这 4 个一
起喂进我们的统一观测流。

姊妹项目 `zonestream-archive` 归档上游的小体量 JSON topic
（`newly_registered_domain` 等）；本仓库专门处理大体量测量流：在
GitHub Actions（多 Gbps 网络）上流式消费，并把每条原始记录聚合成紧凑的
Parquet 文件。

## 数据存哪里

**每 12 小时一个 Release**，tag 为 `snap-YYYY-MM-DD-HH`，其中
`HH ∈ {00, 12}` 标记窗口结束时间。每个 topic 的每个 shard 上传一个 Parquet 文件：

```
snap-2026-05-25-00/
  newly_registered_domains_measurements.shard-0.parquet  (~80 MB, 去重后)
  newly_registered_domains_measurements.shard-1.parquet
  …
  newly_registered_fqdn_measurements.shard-0.parquet     (~30 MB)
  …
  newly_issued_certificates_measurements.shard-0.parquet (~200 MB)
  …
  certstream_domains.shard-0.parquet                     (~1-2 MB)
  certstream_domains.shard-1.parquet
```

所有 Parquet 文件用 **zstd-3 压缩 + 字典编码**（Parquet 字符串列默认开启）。
单个 12h 窗口大致 1 GB，跨 20 个 shard 文件。

### Schema 1：Avro DNS topic — `consume_group.py` 输出

3 个 `*_measurements` topic 共享同一个 16 列观测 schema。每行 = 这个窗口内
看到的一个唯一 `(kind, key)` 三元组，附 `first_ts` / `last_ts` / `n` 聚合字段
（DarkDNS 在每个 (domain, IP) 上发起 ~10-300 次重复查询，都被这里折叠成一行）。

| 列名 | 类型 | 含义 |
|---|---|---|
| `k` | string | 记录类型：`ip` / `ns` / `ns_ip` / `mx`（**查询前务必先 filter `k`**）|
| `topic` | string | `domains` / `fqdn` / `certs`（简写标签）|
| `d` | string | 候选域名（`k='ns_ip'` 时为 NULL）|
| `s` | string | NS 主机名（`k='ns'` 或 `'ns_ip'`）|
| `m` | string | MX 主机名（`k='mx'`）|
| `q` | string | DNS qtype `A` 或 `AAAA`（`k='ip'` 或 `'ns_ip'`）|
| `ip` | string | IPv4/v6 地址（`k='ip'` 或 `'ns_ip'`）|
| `a` | string | ASN 十进制字符串（OpenINTEL 原生格式）|
| `c` | string | ISO 3166-1 alpha-2 国家码 |
| `p` | string | IP 前缀（CIDR 形式）|
| `pr` | int64 | MX preference（`k='mx'`）|
| `tl` | int64 | TTL（response_ttl，秒）|
| `fs` | int64 | first_ts（ms epoch；窗口内最早的 broker_ts）|
| `ls` | int64 | last_ts（ms epoch；最晚的）|
| `n`  | int64 | 这一行代表的原始观察次数 |
| `rc` | int64 | DNS rcode（仅非零时设值）|

NULL 用来区分 kind 子集 —— 例如 `k='ns'` 行 `s` 有值，`ip`/`q`/`a`/`c`/`p`
都是 NULL。**查询时永远先按 `k` 过滤**，否则会跨 kind 误聚合。

#### kind 派生规则与 NULL 分布

`k` 列不是 broker 给的，是 `consume_group.py` 根据 `query_type` 和
"qname 是否等于主域" 派生出来：

| `query_type` | `qname == 主域` | 派生 `k` | 含义 |
|---|---|---|---|
| `A` / `AAAA` | 是 | `ip` | 主域解析到的 IP |
| `A` / `AAAA` | 否 | `ns_ip` | 该测量返回的某个 NS 主机自己的 IP |
| `NS` | 是 | `ns` | 主域的 NS 委派 |
| `MX` | 是 | `mx` | 主域的 MX 记录 |

去重 key 的形态因 kind 而异（每个唯一 key 在窗口内对应输出一行）：

- `ip`:    `(kind, topic_tag, domain, qtype, ip, rcode)`
- `ns_ip`: `(kind, topic_tag, ns_hostname, qtype, ip, rcode)` —— 此时 `d`
  列为 NULL，因为这条记录挂在 NS 主机上而不是某个域名上
- `ns`:    `(kind, topic_tag, domain, ns_hostname, rcode)`
- `mx`:    `(kind, topic_tag, domain, mx_hostname, mx_preference, rcode)`

第二次起出现相同 key 时只更新聚合字段：`fs = min(原 fs, ts)`、
`ls = max(原 ls, ts)`、`n += 1`。所以 `n` 只反映**本 12h 窗口**的重复
次数，不是 DarkDNS 完整 48h 测量周期的总次数。

按 kind 的非 NULL 列速查：

| kind | 非 NULL 列 |
|---|---|
| `ip` | `d, q, ip, a, c, p, tl, fs, ls, n`（+ 非零 `rc`）|
| `ns_ip` | `s, q, ip, a, c, p, tl, fs, ls, n`（**`d` 为 NULL**）|
| `ns` | `d, s, tl, fs, ls, n` |
| `mx` | `d, m, pr, tl, fs, ls, n` |

`a` / `c` / `p`（ASN / 国家 / 前缀）是 OpenINTEL 上游测量管线就富化好的，
本仓库不做 GeoIP 查询，直接透传。

### Schema 2：`certstream_domains` — `consume_json.py` 输出

CT log entry → 域名清单映射。一行 = 一条 CT log entry。

| 列名 | 类型 | 含义 |
|---|---|---|
| `certIndex` | int64 | CT log 内部 entry 索引 |
| `seen` | int64 | 观察到 CT entry 的 unix 秒 |
| `submission_timestamp` | int64 | 证书提交到 CT log 的 unix 秒 |
| `source` | string | CT log 名（如 `Sectigo 'Tiger2026h2'`）|
| `updateType` | string | `X509LogEntry` 或 `PrecertLogEntry` |
| `fingerprint` | string | SHA1 hex `AA:BB:...`（每张证书唯一）|
| `domain_list` | list&lt;string&gt; | 证书里全部域名（CN + SAN）|
| `sld_list` | list&lt;string&gt; | 从 `domain_list` 派生的去重二级域 |

未知字段（schema 漂移）会用 `WARN` 日志一次然后丢弃；shard 统计里的
`unknown_fields_seen` 字段会列出来 —— 看到了就更新
`scripts/consume_json.py` 的 schema。

### 跨 schema join 主键

4 个 topic 之间能用这些字段串起来：
- **`fingerprint`** —— certstream_domains 有；Avro 测量记录里也有（在原始
  `MeasurementResult.id` 里）。
- **`certIndex`** —— certstream_domains 有；Avro 记录的 `cert_index` 字段
  里也有（CT-触发的测量）。
- **`domain`** —— Avro 观测里是 `d` 列；certstream_domains 里在
  `domain_list` / `sld_list` 里。

本仓库的 Avro 提取只保留候选 domain（`d` 列），不保留每条 record 的
`cert_index`。要回溯到具体 CT entry，按 `domain` 在 certstream_domains 里查。

## 工作原理

`consume.yml` 在 00:30 和 12:30 UTC 定时运行，也支持手动触发。每次采集
截至 00:00 或 12:00 UTC 的 12 小时窗口。任务发现四个配置主题的全部 Kafka
分区，并把确切的偏移量范围保存为 `capture-plan.json`。

| 主题 | 格式 | 每个 Kafka 分区的分片数 | 当前分区数 |
|---|---|---:|---:|
| `newly_issued_certificates_measurements` | Avro DNS | 3 | 1 |
| `newly_registered_fqdn_measurements` | Avro DNS | 4 | 4 |
| `newly_registered_domains_measurements` | Avro DNS | 11 | 4 |
| `certstream_domains` | JSON | 2 | 1 |

当前共 65 个分片，最多同时运行 20 个任务。Kafka 分区 0 沿用原文件名，
其他分区在同一套 `<topic>.shard-<N>.parquet` 编号后扩展。原有 SQL
可继续使用相同的 Parquet 字段和观测聚合规则。

各任务读取固定的半开偏移量区间。遇到跳号、解码错误或提前退出时，任务在
上传前报错。采集工作流确认所有分片后写入 `capture-complete.json`，
再将确切快照标签传给 `parking-daily`。日报生成并更新累计状态后，用相同
标签触发 `parking-archive`。

下载脚本等待新快照的完成标记。旧快照沿用原布局。月度审计会列出缺失窗口，
并标记使用旧布局的输入。

### 为什么用 Parquet（替代 gzipped JSONL）

仓库以前输出 gzipped JSONL，后来切到 Parquet zstd-3，是基于在相同数据上
实测的加速：

| 查询 | gunzip+grep | gunzip+python | duckdb+Parquet | 加速 |
|---|---:|---:|---:|---:|
| 点查 1 个 domain (6 shards) | 4.5s | 111.6s | **0.36s** | 310× vs python |
| Top-15 hosting ASN（聚合）| n/a | 112.2s | **0.26s** | 430× |
| NS 跨 18 shards (~2 GB gz) | n/a | 464.9s (7m38s) | **0.35s** | **1300×** |

avro_dns topic 文件还小了约 34%。`certstream_domains` 只小了 11%（因为多
数字节是高熵 fingerprint hex，gzip/zstd 都压不动）—— 但**格式一致让跨
topic JOIN 一行 SQL 搞定**。

### 自动补漏

`retry.yml` 每两小时检查最近一个到期的窗口，复用原偏移量清单，
从第一个未完成环节恢复。手动触发可以指定 UTC 日期和小时，
`dry_run=true` 会显示待恢复环节。Kafka 可以补回仍在保留期内的数据。

### 滚动清理

`cleanup.yml` 每天 **06:00 UTC** 跑（卡在 `retry.yml` 之后、下一次
`consume.yml` 之前，不会跟还在写入的 release 撞车）。它列出所有匹配
`snap-YYYY-MM-DD-HH` 的 tag，解析里头的日期，把超过 **30 天**的
release 全部删掉 —— GitHub Release（asset + 页面）和对应的 git tag 一起
清（`gh release delete --cleanup-tag`）。非 `snap-*` 的 tag 不动。手动
dispatch 支持 `keep_days`（默认 `30`）和 `dry_run`（默认 `false`），后者
只打印会被删的列表，不实际动手。

## 查询

推荐用 [DuckDB](https://duckdb.org)：原生读 Parquet，支持 HTTP 直读
（`httpfs`）、自动 multi-file glob、predicate pushdown 跳过无关 row group。

### 单窗口查询

```sql
-- 单窗口的 hosting ASN 分布
duckdb -c "
SELECT a AS asn, COUNT(*) AS rows
FROM 'snap-2026-05-25-00/newly_registered_domains_measurements.shard-*.parquet'
WHERE k='ip'
GROUP BY a ORDER BY rows DESC LIMIT 15"

-- IP 切换最频繁的域名（IP-churn 信号）
duckdb -c "
SELECT d AS domain, COUNT(DISTINCT ip) AS distinct_ips
FROM 'snap-2026-05-25-00/newly_registered_domains_measurements.shard-*.parquet'
WHERE k='ip' AND d IS NOT NULL
GROUP BY d ORDER BY distinct_ips DESC LIMIT 20"

-- 跨 topic JOIN：找 CT 发证的域名同时被我们测量到的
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

### NS 维度分析

NS 委派靠两类行：`k='ns'`（域名 `d` → NS 主机名 `s`）和 `k='ns_ip'`
（NS 主机名 `s` → IP / AS / 国家）。下面的例子都打在
`newly_registered_domains_measurements`（新注册主域）上。

```sql
-- 1) 列出委派给指定 NS 主机的所有新域名
duckdb -c "
SELECT d AS domain, fs, ls, n
FROM 'snap-2026-05-25-00/newly_registered_domains_measurements.shard-*.parquet'
WHERE k='ns' AND s='dns1.namecheaphosting.com'
ORDER BY fs"

-- 2) NS 集中度排行（哪些 NS 集群当天接到最多新域名）
--    NS 通常成对部署（ns1/ns2/…），后缀匹配比精确匹配更稳
duckdb -c "
SELECT s AS ns_host,
       COUNT(DISTINCT d) AS new_domains,
       SUM(n)            AS total_measurements,
       MIN(fs) AS first_ms, MAX(ls) AS last_ms
FROM 'snap-2026-05-25-00/newly_registered_domains_measurements.shard-*.parquet'
WHERE k='ns' AND ends_with(s, '.cloudflare.com')
GROUP BY s ORDER BY new_domains DESC"

-- 3) 按 NS 的 ASN 反查 —— 先用 k='ns_ip' 收 NS hostname 集合，再回查 k='ns'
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

-- 4) NS → 域名 → 托管 AS：某 NS 上的域名都托管在哪些 AS
--    NS 单一但托管 AS 高度集中（甚至与 NS 同 AS）→ 滥用 hosting + 自营 NS 组合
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

-- 5) 换 NS 检测：跨两个窗口比较 NS 集合（域名通常 2+ NS，要按集合比，不能用 MIN/MAX）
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

注意：

- 三个 Avro topic 都会出 `k='ns'` 行；只看新注册主域时用
  `newly_registered_domains_measurements` 文件名锁定（或加 `topic='domains'`
  过滤）。想包含 CT log 触发的域名再 union `certs`。
- 短时间内同一 NS 突然涌入大量新域名（`last_ms - first_ms` 很小、
  `new_domains` 突增）—— 典型的批量注册 / DGA / 滥用注册商信号。
- ccTLD 主域基本拿不到，详见 "注意事项"。

### 跨日查询 / 纵向跟踪

```sql
-- 找昨天到今天 hosting AS 切换的域名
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

-- 多窗口 glob 扫描 (filename=true 加一列来源路径)
duckdb -c "
SELECT filename, d, ip, first_ts, n
FROM read_parquet('snap-2026-05-*/newly_registered_domains_measurements.shard-*.parquet', filename=true)
WHERE d = 'example.com' AND k = 'ip'
ORDER BY first_ts"
```

### 直接从 GitHub Releases 查（不下载）

DuckDB 的 `httpfs` 扩展可以直接 query Release asset 的远端 URL：

```sql
duckdb -c "
INSTALL httpfs; LOAD httpfs;
SELECT COUNT(*) FROM
  'https://github.com/wangmm001/dns-tracking/releases/download/snap-2026-05-25-00/newly_registered_domains_measurements.shard-0.parquet'
WHERE k='ip'"
```

### 镜像到本地归档

仓库只保留最近 30 天的 release（见上面"滚动清理"）。想长期留存、或者要
频繁重复跑大查询，就把数据镜像到本地。`archive/download_releases.py` 把
parquet 资产放成 Hive 分区目录树，DuckDB 不需要手写 glob 就能直接查：

```
$ARCHIVE/topic=<topic>/date=YYYY-MM-DD/hour=HH/shard-<N>.parquet
```

**无需 GitHub 登录**（走匿名 REST API）。**幂等可补漏**：每次跑都扫描全部
`snap-YYYY-MM-DD-HH` release 和本地文件按字节数比对，**只下本地缺的**。
所以单条 cron 就够 —— 漏跑的下次自动补上。下载走 `<file>.part` + 原子
rename，跑到一半被杀也不会留下"看起来完整其实是半截"的文件。

```bash
export ARCHIVE=$HOME/dns-tracking-archive

# 全量镜像（或后续跑作为增量补全）
python3 archive/download_releases.py

# 冷启动：把前几周历史分多次跑，摊薄带宽
python3 archive/download_releases.py --max-releases 2

# 限定 topic / 时间窗
python3 archive/download_releases.py \
  --topic newly_registered_domains_measurements --since 2026-05-20
```

配套的 `archive/archive.sql` 给本地归档注册好 DuckDB 视图
（`observations` / `samples` / `inventory`），可以直接把 `topic` / `date`
/ `hour` 当真实列来过滤：

```bash
duckdb dns.duckdb -init archive/archive.sql -c "
  SELECT topic, date, hour, count(*) AS rows
  FROM   observations
  GROUP  BY 1, 2, 3
  ORDER  BY date DESC, hour DESC, topic"
```

Crontab（每小时一次；漏跑下次自动补）：

```cron
17 * * * * ARCHIVE=$HOME/dns-tracking-archive /usr/bin/python3 \
  /path/to/dns-tracking/archive/download_releases.py \
  >> $HOME/dns-tracking-archive/_logs/cron.log 2>&1
```

冷启动时可设 `GH_TOKEN`（或 `GITHUB_TOKEN`），把匿名 60 req/h 限速
提升到 5000 req/h。

## 本地消费

不走 GitHub Actions 的临时消费：

```bash
# 缓存 Avro schema (一次性)
curl -sS http://schema.zonestream.openintel.nl/subjects/newly_registered_domains_measurements/versions/latest \
  | jq -r .schema > schemas/measurement_id_1.json

# Python 依赖
pip install fastavro confluent-kafka pyarrow

# 拉 domains topic 一个 shard 的最近 1h
NOW=$(($(date +%s) * 1000))
python scripts/consume_group.py \
    --topic newly_registered_domains_measurements \
    --group local-test-$$ \
    --start-ms $((NOW - 3600000)) --end-ms $NOW \
    --shard-index 0 --shard-count 1 \
    --max-msgs 100000 \
    --out-obs /tmp/local.parquet

# 查
duckdb -c "SELECT k, COUNT(*) FROM '/tmp/local.parquet' GROUP BY k"
```

`scripts/consume_json.py` 同样用法用于 `certstream_domains`。

## 修改 / 扩展

- 修改 `.github/shards.json` 可以调整每个 Kafka 分区的分片数。工作流最多同时
  运行 20 个任务。GitHub 托管的单个任务须在 6 小时内完成。
- **新增一个 Avro DNS topic** —— 在 `.github/shards.json` 里加，
  `format: avro_dns`。该 topic 在上游 schema registry 的 Avro schema
  必须是 id=1（其他 id 需要改 schema 缓存逻辑）。
- **新增一个 JSON topic** —— 在 `.github/shards.json` 里加，
  `format: json`，然后在 `scripts/consume_json.py` 顶部的 `TOPIC_SCHEMAS`
  里加一条 schema 定义。字段类型用 pyarrow type：`pa.string()`,
  `pa.int64()`, `pa.list_(pa.string())` 等。
- **已有 JSON topic 出现 schema 漂移** —— 未知字段会被 WARN 日志一次，
  shard 统计里 `unknown_fields_seen` 列出。看到了就更新 `TOPIC_SCHEMAS`
  重跑。

## 历史数据兼容

切到 Parquet 之前的 release（`snap-2026-05-23` 及更早）里是 `.jsonl.gz`
文件，用旧的 record-per-line JSON schema。DuckDB 两种格式都能读 ——
`read_json('*.jsonl.gz')` 和 `read_parquet('*.parquet')` 都行，需要的话
一句 `UNION` 串起来。**老数据不会自动转格式**；要全 Parquet 的话，手动
`workflow_dispatch` 带 `day`/`hour` 输入重跑那个窗口即可。

## 注意事项

- DarkDNS 设计上对每个域名 48 小时内做 ~288 轮主动测量，但**实测是 burst
  调度**（峰值在 CT 检测后 ~7h 和 ~37h，不是文字面的每 10 分钟一次）。
  观测记录里的 `n` 列只表示**这个窗口内**的重复次数，不代表完整 48h 历史。
- ASN + GeoIP 富化数据来自 OpenINTEL 测量 pipeline，不是本仓库加的 ——
  `a` 和 `c` 列直接从 Avro 源拿过来。
- **ccTLD 在上游几乎完全缺失** —— OpenINTEL 只能看到 ICANN CZDS 收录的
  TLD（基本上全部 gTLD）加上 `.ch` / `.li`。主流 ccTLD（`.de`, `.uk`,
  `.fr`, `.cn`, `.jp` 等）在这里看不到。详见姊妹仓库 `zonestream-archive`
  的 README。
- DarkDNS 的 `measurement_node` 字段显示所有观察都来自**单一物理节点**
  （OpenINTEL 在荷兰的 `enschede-01`）上的 16 个并行 worker 进程 ——
  论文里写的 "16 nodes" 其实是 worker instance 数，不是地理分布的
  vantage point。**不能用这数据做地理偏置 / cloaking 研究**。
