# Session 3 notes: storage and caches

Short reference of what we covered. The numbers below were measured in lab 3: run it again to see them yourself (compare the ratios, not the seconds: your laptop is different).

## 1. Where data lives
Each stage of a pipeline has its own store. The question is never "which database" but "which store for which job".

| Family | Examples | Good at | Bad at |
|---|---|---|---|
| Log | Kafka | Ordered events, replay, days of retention | Queries, long-term storage |
| Object store | S3, MinIO | Huge, cheap files; scans | Single-row updates, low latency |
| HDFS | Hadoop clusters | Files next to the compute (legacy) | Operating it; cloud elasticity |
| Relational | Postgres | SQL, joins, transactions | Petabytes, very high write rate |
| Key-value | Redis, Cassandra | Lookup by key in milliseconds | Ad-hoc queries and scans |
| Search | Elasticsearch | Text search, filters | Being the source of truth |

Examples: 3 years of clicks for analysts = object store with Parquet. Last 5 products viewed by a user in 10 ms = key-value store. Orders with joins and transactions = relational database. Free-text search = search engine.

## 2. Row format vs columnar format
- **Row format** (JSON, CSV): one record after another. To read one column you read everything.
- **Columnar format** (Parquet, ORC): each column stored together and compressed. A query that needs 2 columns reads 2 columns.

Parquet also stores the schema and statistics (min, max) per chunk, so a filter can skip chunks.

Measured in lab 3 (2 million events, 8 columns):

| | JSON | Parquet |
|---|---|---|
| Size on disk | 342 MB | 29 MB (about 12 times smaller) |
| Revenue by category | about 1.9 s | about 0.4 s |
| `count(*)` | about 1 s | about 0.1 s |

Use JSON for Kafka messages and debugging, Parquet for analytics.

## 3. Partitioning and pruning
`df.write.partitionBy("day").parquet(path)` writes one folder per value: `day=2026-12-01/`, `day=2026-12-02/`, ...

When a query filters on the partition column, Spark reads only the matching folders: **partition pruning**. In `explain()` look at the `FileScan parquet` line: `PartitionFilters: [... (day = 2026-12-03)]` means folders were pruned, `PartitionFilters: []` means they were not.

Choose the partition column well:

| Column | Distinct values | Verdict |
|---|---|---|
| `day` | 7 per week | Good: filtered often, few values |
| `country` | 5 | Good if you filter on it |
| `user_id` | 5000 | Bad: thousands of tiny folders |
| `event_id` | millions | Never |

Aim for files of 128 MB to 1 GB: fewer, larger files, and folders you actually filter on.

## 4. Small files
Each file costs one task, one footer read and one metadata call. Many small files are slow, even when the total size is small.

Measured in lab 3 (the same 200 000 rows): 400 files took about 0.5 s and 6.2 MB; the same data in 4 files took about 0.12 s and 4.3 MB.

Streaming creates small files: each micro-batch writes new files. A trigger every 10 seconds with 4 output files is 8 640 batches x 4 = **34 560 files per day**. Fixes: a longer trigger, fewer output partitions (`coalesce`), and compaction (`OPTIMIZE` with Delta, next session).

## 5. Hot, warm, cold, retention
| Tier | Age | Where | Cost and speed |
|---|---|---|---|
| Hot | Hours to days | Kafka, Redis, a database on SSD | Expensive, milliseconds |
| Warm | Weeks to months | Parquet or Delta on an object store | Cheap, seconds |
| Cold | Years | Archive storage class | Very cheap, minutes to hours |

**Retention** is how long you keep each tier. Decide it per dataset and write it down. Personal data must be deleted when the purpose ends or on request (GDPR).

## 6. Caches: what each one is
The word cache covers different things. For each one ask: where does it live, does it survive a restart, who clears it.

| What | Where | Survives a restart? | Who clears it |
|---|---|---|---|
| Spark `cache()` | Executor memory, then disk | No | `unpersist()` or end of the application |
| Shuffle files | Executor local disk | No | Spark, when the application ends |
| Checkpoint | A folder you choose | Yes | You (delete the folder: the query starts over) |
| State store | Executor memory + checkpoint | Yes (restored from the checkpoint) | The watermark |
| Delta disk cache | Local SSD (Databricks only) | No | Automatic eviction |
| Redis serving cache | Redis memory | Depends on its configuration | TTL, or your code |
| OS page cache | Machine RAM | No | The operating system |

### Spark `cache()`
```python
df.cache()        # lazy: only marks the DataFrame
df.count()        # first action: computes and fills the cache
df.unpersist()    # frees the memory
```
Measured in lab 3 (JSON source, 3 actions): without cache about 2.6 s per action. The first action with `cache()` took about 10 s (it also fills the cache), then about 0.4 s per action. The cache pays off after **3 to 4 reuses**.

Do not cache: a DataFrame used once, data larger than memory (it spills to disk), a source that keeps changing (stale data), a streaming DataFrame.

### Serving cache (cache-aside)
The API asks Redis first. **Hit**: answer in about a millisecond. **Miss**: query the database, store the result in Redis with a **TTL** (time to live), answer. Cost: the cache can be stale until the TTL ends or until you invalidate the key. A dashboard KPI can be 30 seconds old; an account balance cannot.

| Strategy | How | Risk |
|---|---|---|
| TTL | The entry expires after N seconds | Stale until the TTL ends |
| Invalidate on write | Delete the key when the source changes | Forgetting a code path |
| Write-through | Write to the database and the cache together | The two can disagree |

## 7. Check yourself
1. Which store for: "show the last 5 products a user viewed in under 10 ms"?
2. Why is Parquet faster than JSON for `sum(amount) group by category`?
3. What does `PartitionFilters: [(day = 2026-12-03)]` in `explain()` tell you?
4. Why is `partitionBy("user_id")` a bad idea with 5000 users?
5. A stream writes 3 files every 20 seconds. How many files per day?
6. You call `df.cache()` and nothing seems to happen. Why? When does it pay off?
7. A query is restarted: which of these survive, `cache()`, the checkpoint, the state store?

<details>
<summary>Answers</summary>

1. A key-value store such as Redis.
2. Only the needed columns are read (2 out of 8), each column is compressed, and there is no text parsing.
3. Spark pruned the folders: it reads only the day 2026-12-03.
4. It creates 5000 folders of tiny files: slow to list and to read.
5. 86 400 / 20 = 4 320 batches, times 3 files: 12 960 files per day.
6. `cache()` is lazy: the first action fills it. It pays off after about 3 to 4 reuses of the same DataFrame.
7. The checkpoint and the state store (restored from the checkpoint). `cache()` is lost.
</details>

## 8. Lab 3 recap
| Part | What you saw |
|---|---|
| A | Parquet is about 12 times smaller than JSON and several times faster for a column query |
| B | `partitionBy("day")` gives 7 folders; `explain()` shows `PartitionFilters` and Spark reads one folder |
| C | `cache()` costs time on the first action and pays off after 3 to 4 reuses; check the Storage tab |
| D | 400 small files are several times slower than the same data in 4 files |

The lab writes about 800 MB in `/data/lab3`. The last cell of the notebook deletes it.

## Next: session 4 (Wednesday 9 December, morning)
The lakehouse: Delta Lake on top of Parquet (transactions, schema, time travel, `MERGE`, `OPTIMIZE`) and the Bronze / Silver / Gold layers.
