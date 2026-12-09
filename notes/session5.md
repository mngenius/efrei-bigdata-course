# Session 5 notes: serving the results

Short reference of what we covered. The numbers below were measured in lab 5: run it again to see them yourself.

## 1. One stream, many consumers
The pipeline ends in several places at once. Each consumer reads a different store because it needs a different latency and freshness.

| Consumer | Latency | Freshness | Guarantee | Cost |
|---|---|---|---|---|
| BI, SQL, dashboard | Seconds | Seconds to minutes | Reads a table: consistent | Medium |
| API + Redis cache | Milliseconds | TTL (seconds) | Can be stale | Low per request |
| Alerts via Kafka | Seconds | Live | At-least-once: the consumer must be idempotent | Low |
| ML scoring | Batch or online | Hours or live | Same features in training and serving | High |
| Search index | Near real time | Seconds | Eventually consistent | Medium |

Use the four criteria (latency, freshness, guarantee, cost) as a checklist for your project and in design questions.

Examples: a weekly revenue report = BI query on Gold. "Bought 120 times today" on a product page = API with Redis and a short TTL. Block a card after 5 payments in a minute = alert consumer on Kafka. Find an order by free text = search index fed from Silver.

## 2. Dashboards
Dashboards read small Gold tables, never the raw stream. In lab 5 a streaming query aggregates purchases per minute and category and **upserts** them into the Postgres table `revenue_per_minute`; Grafana reads it (http://localhost:3000, dashboard *Shop revenue (lab 5)*).
- Upsert by key (window, category): idempotent, replay-safe.
- The **newest minute keeps changing** in `update` mode until the watermark passes the end of its window. A dashboard shows the live value; an audit report must read finished windows.
- The dashboard refresh (5 s) is not the freshness of the data.

## 3. An API with a cache (cache-aside)
1. Ask Redis. 2. **Hit**: answer. 3. **Miss**: ask the database, store the result in Redis **with a TTL**, answer.

```python
def revenue_cached(category, ttl=30):
    key = f"revenue:{category}"
    cached = r.get(key)
    if cached is not None:
        return float(cached), "hit"
    value = revenue_db(category)
    r.set(key, value, ex=ttl)
    return value, "miss"
```
Measured in lab 5: a miss takes about 300 ms (we add a 300 ms sleep to simulate an expensive query), a hit about 1 ms in Python and about 9 ms through the HTTP API. With 4 keys and 20 requests, 16 are hits.

The price is **staleness**: the cache returns the old value until the TTL ends (8 seconds after filling, the database had moved on and the cache had not). Choose the TTL from the business: how old may the value be? 30 s for a dashboard KPI is fine, for an account balance it is not. The other way to refresh is **invalidation**: delete the key when the source changes (exact, but you must never forget a code path).

| Problem | What happens | Mitigation |
|---|---|---|
| Stale data | Old value until the TTL ends | Short TTL, or invalidate on write |
| Stampede | A popular key expires: many requests miss at once | Random TTL spread, one request refills |
| Cold start | Empty cache after a restart: all misses | Warm up, or accept a slow start |
| Memory full | Redis must drop keys | `maxmemory` + LRU eviction (the lab Redis: 128 MB) |
| Cache as truth | The data exists only in Redis | Never: the database is the source of truth |

**SQL injection.** The category comes from a user, so it is passed to the database as a **parameter** (`cur.execute(sql, (category,))`), never pasted into the SQL text with an f-string.

## 4. Alerts and idempotent consumers
Alerts are pushed on a Kafka topic (`alerts`) and a consumer acts. Kafka delivers **at least once** (session 2), so after a crash or a replay the same alert can come twice. Make the consumer **idempotent**: Redis `SET key value NX EX 3600` writes only if the key does not exist and returns `True` the first time.

```python
first_time = r.set(f"alert:{alert['event_id']}", 1, nx=True, ex=3600)
if first_time:
    ...   # act: call, block, send an email
```
In lab 5 the replay of the same offsets printed only "duplicate skipped". The TTL of 3600 s means the guarantee holds for one hour: choose it like a watermark delay. Also: a **dead letter topic** for messages that cannot be handled, and **rate limiting** against alert fatigue.

## 5. ML scoring and search (short)
- **ML**: train offline on Silver or Gold history, score online in the stream or behind an API. The classic bug is **training/serving skew**: a feature computed differently in the two places.
- **Search index** (Elasticsearch): a derived copy of Silver, near real time, can lag. Never the source of truth: you can rebuild it from Silver.

## 6. Check yourself
1. Which consumer for: "show each user the revenue of their favourite category, 10 000 requests per second"?
2. Why does the newest minute change on a dashboard?
3. What is the price of a cache, and how do you choose the TTL?
4. A popular cache key expires and 1000 requests arrive at once. What is this called?
5. Why is an alert consumer made idempotent?
6. Why pass the category as a SQL parameter?

<details>
<summary>Answers</summary>

1. An API with a Redis cache (milliseconds, a TTL of a few seconds), filled from Postgres or Gold.
2. The window is still open and the query is in `update` mode: the row is rewritten at every batch until the watermark passes the window.
3. Staleness: the cache can show an old value until the TTL ends or you invalidate. Choose the TTL from how old the value may be for the user.
4. A cache stampede. Spread the TTLs randomly, or let a single request refill the key.
5. Because Kafka delivers at least once: a replay can bring the same alert again, and the action (a call, a block) must happen once. `SET NX` makes that atomic.
6. To prevent SQL injection: a parameter is always treated as data, never as SQL.
</details>

## 7. Lab 5 recap
| Part | What you saw |
|---|---|
| A | A streaming query fills a KPI table in Postgres; Grafana shows it and refreshes every 5 s |
| B | Cache-aside with Redis: miss about 300 ms, hit about 1 ms; stale value until the TTL; 16 hits out of 20 API calls |
| C | An alert consumer on Kafka; a replay is harmless thanks to `SET NX` |
| D | Choosing the consumer from latency, freshness, guarantee and cost |

## Your team project
The use case, the milestones and the rules are in the [README, section 6](../README.md#6-team-project-steps-and-deadlines). Dates: **M1 Sunday 20 December**, **M2 Saturday 9 January**, clinic Wednesday 13 January, **freeze Monday 18 January 23:59** (tag `freeze-<team-name>`), demos Tuesday 19 January.

## Next: session 6 (Wednesday 13 January, morning)
Reliability and operations: exactly-once end to end, idempotent sinks, backpressure, monitoring (lag, batch duration, state size), a crash and recovery drill on your own project, and the project clinic.
