# Session 4 notes: the lakehouse

Short reference of what we covered. The numbers below were measured in lab 4: run it again to see them yourself.

## 1. Warehouse, lake, lakehouse
| | Data warehouse | Data lake | Lakehouse |
|---|---|---|---|
| Storage | Proprietary, managed | Files on object storage | Files on object storage |
| Format | Closed | Open (Parquet, JSON) | Open (Parquet + a log) |
| Transactions, updates | Yes | No | Yes |
| Schema control | Strict | None | Enforced, can evolve |
| Cost | High | Low | Low |

A plain folder of Parquet files has five problems: a crash leaves half-written files, there is no update or delete, two writers overwrite each other, anyone can write the wrong schema, and there is no history. A **table format** fixes all five with one idea: a **transaction log**.

## 2. Delta = Parquet files + a transaction log
```
silver/
  part-0000-....parquet          data files
  _delta_log/
    00000000000000000000.json    create table
    00000000000000000001.json    MERGE: add files
    00000000000000000002.json    MERGE: remove 1, add 1
```
- Each commit adds one JSON file listing the files added and removed. **Version N** is the log up to file N.
- A reader works on one version (a snapshot), even if a writer commits meanwhile.
- **Atomic**: a commit is one new log file, which exists or not. **Consistent**: the schema is checked at write time. **Isolated**: readers see one version. **Durable**: files stay on the object store. Two writers: optimistic concurrency, the second commit is checked and may retry.

## 3. Bronze, Silver, Gold
| Layer | Content | Write mode | Who reads it |
|---|---|---|---|
| Bronze | Raw lines as they arrived, plus batch and ingest time | Append | Data engineers (replay) |
| Silver | Typed, validated, one row per key | `MERGE` (upsert) | Analysts, ML, next jobs |
| Gold | KPIs per category, day, user | Overwrite or `MERGE` | Dashboards, APIs, reports |

Rules: Bronze keeps malformed lines and duplicates on purpose and is never cleaned, so you can **replay** after a bug. The later the layer, the stricter the quality rules.

## 4. MERGE: the upsert
```sql
MERGE INTO silver s
USING updates u
ON s.order_id = u.order_id
WHEN MATCHED AND u.updated_at > s.updated_at THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```
- New order: inserted. Newer event: updated. Old or repeated event: ignored.
- Replaying a batch changes nothing: **idempotent**, which is what at-least-once Kafka needs. In lab 4, running batch 2 twice gives 1200 orders and 400 paid both times; a plain `append` would give duplicates.
- Several events for one key in the same batch: keep the latest first (`row_number()` over `updated_at`).

## 5. Schema enforcement and evolution
A write with a column that is not in the table is **refused** (`AnalysisException`). To add the column on purpose: `.option("mergeSchema", "true")`; old rows get `null`. A table that refuses bad writes is a contract between producers and consumers.

## 6. Time travel and RESTORE
```sql
DESCRIBE HISTORY silver                         -- versions, operation, metrics
SELECT * FROM silver VERSION AS OF 3            -- read an old version
RESTORE TABLE silver TO VERSION AS OF 3         -- roll back (a new version, nothing is lost)
```
Incident routine: find the bad version in the history, read the version before and compare, restore, fix the **cause** (a validation rule), replay the batch from Bronze.

Worked example from lab 4: a producer sent amounts in cents for 300 orders. Silver went from 400 to 700 paid orders, the maximum amount from 99 to 9900, and the Gold revenue from 21 710 to 1 653 710 (76 times more). Time travel showed that 300 rows changed in the last version (`o0401` to `o0700`); `RESTORE` brought the total back to 21 710; a limit on the amount in the cleaning step kept the bad rows out when batch 3 was replayed.

## 7. OPTIMIZE and VACUUM
| Command | What it does | Effect on time travel |
|---|---|---|
| `OPTIMIZE` | Compacts many small files into a few big ones | None: old files stay |
| `VACUUM` | Deletes files that no kept version uses (default retention 7 days) | Versions older than the retention are lost |

Lab 4: 30 small appends gave 30 files in the table; after `OPTIMIZE` the table has 1 file, but 31 data files are still on disk (the 30 old ones belong to old versions). Streaming jobs create small files: schedule `OPTIMIZE`.

## 8. Delta, Iceberg, Hudi
| | Delta Lake | Apache Iceberg | Apache Hudi |
|---|---|---|---|
| Metadata | Transaction log (JSON) | Snapshots and manifests | Timeline and indexes |
| Strength | Spark integration, simple | Many engines, partition evolution | Fast upserts, incremental reads |
| Typical engines | Spark, Databricks | Spark, Flink, Trino, Snowflake | Spark, Flink |

Same idea in all three: metadata on top of Parquet files gives ACID, schema and time travel. Choose by your engines and your cloud.

## 9. Check yourself
1. Why does Bronze keep malformed lines and duplicates?
2. Name two problems of a plain Parquet folder that a Delta table solves.
3. What does the condition `u.updated_at > s.updated_at` protect against?
4. You replay a batch through a `MERGE`. What happens to the row count?
5. A bad batch reached Silver. What are the steps, and what is still available in Bronze?
6. After `OPTIMIZE`, why are there still old files on disk?

<details>
<summary>Answers</summary>

1. To replay: if the cleaning has a bug or the rules change, you rebuild Silver from the raw data.
2. Any two of: atomic commits (no half-written data), updates and deletes, concurrent writers, schema enforcement, history and time travel.
3. An old or retransmitted event overwriting a newer state.
4. It does not change: matched rows are updated only if newer, and the others are already there.
5. Find the bad version in `DESCRIBE HISTORY`, compare with the version before, `RESTORE`, add a validation rule, replay from Bronze. Bronze still has the raw batch.
6. The old files belong to old versions (time travel). `VACUUM` removes them after the retention.
</details>

## 10. Lab 4 recap
| Part | What you saw |
|---|---|
| A | Bronze: 1725 raw lines in 2 versions; the table is the `_delta_log` |
| B | Silver: 900 then 1200 orders (400 paid); a replay changes nothing |
| C | Gold: revenue per category, total 21 710 |
| D | Bad batch: 700 paid, max 9900, revenue 1 653 710; time travel, `RESTORE`, replay with a limit |
| E | Schema enforcement, `mergeSchema`; `OPTIMIZE`: 30 files to 1 |

Lab 3 (short version) was done in class: parts A and C. Do parts B and D at home: about 35 minutes.

## Your team project
Create your team repository and deliver **M1 on Sunday 20 December** (tag `m1-<team-name>`). All the steps, dates and rules are in the [README, section 6](../README.md#6-team-project-steps-and-deadlines).

## Next: session 5 (Wednesday 9 December, afternoon)
Serving the results: dashboards (Grafana), an API with a Redis cache, an alert consumer. Make sure `docker compose up -d --build` has run, so that Redis and Grafana are available.
