# Spark Performance Optimization — Results

## Setup

- **Execution mode:** Local Spark execution using `local[*]`
- **Spark version:** 3.5.1
- **Driver memory:** 4 GB
- **Environment:** Windows laptop / local development environment
- **Dataset:** Large synthetic investment/fund holdings dataset
  - 50M holdings records
  - 500K assets
  - 200 funds
  - FX rates reference data
- **Business use case:** Compute daily fund NAV using adjusted market value and rank top funds by domicile and date.

---

## Headline Results

| Metric | Slow Pipeline | Optimized Pipeline | Improvement |
|---|---:|---:|---:|
| Main query duration | 4.1 min | 20 sec | ~12x faster |
| Main processing job | 4.1 min | 11 sec | ~22x faster |
| Total tasks | 3,226 | 92 | ~35x fewer tasks |
| Input read | 6.5 GiB | 644.6 MiB | ~10x less input |
| Shuffle read | 2.9 GiB | 100 MiB | ~30x less shuffle |
| Shuffle write | 2.9 GiB | 100 MiB | ~30x less shuffle |
| Slowest stage | 1.1 min | 11 sec | ~6x faster |
| Join strategy | SortMergeJoin | BroadcastHashJoin | Architectural improvement |
| AQE | Disabled | Enabled | Runtime optimization enabled |
| Failed tasks | 0 | 0 | Stable execution |

---

## Optimizations Applied

1. **CSV to Parquet with explicit schema**
   - Replaced CSV reads with Parquet reads.
   - Removed schema inference overhead.
   - Enabled better column pruning and predicate pushdown.

2. **Filter pushdown**
   - Applied early filter on `holding_date >= 2024-06-01`.
   - Reduced the number of records processed after scan.

3. **Broadcast joins on small dimensions**
   - Used `F.broadcast()` for funds, assets, and FX dimension tables.
   - Replaced expensive `SortMergeJoin` with `BroadcastHashJoin`.

4. **Salt key and two-stage aggregation**
   - Added `_salt` for skewed hot funds.
   - Distributed 5 hot funds across 50 salt buckets.
   - Performed partial aggregation first, then final aggregation.

5. **Higher-cardinality window partition**
   - Changed window partitioning from only `domicile` to `domicile + holding_date`.
   - Reduced large window partitions and improved ranking performance.

6. **Adaptive Query Execution enabled**
   - Enabled AQE, skew join handling, and shuffle partition coalescing.
   - Spark coalesced shuffle partitions from 200 down to smaller runtime counts such as 17, 4, and 3.

7. **Coalesce before write**
   - Used `coalesce(8)` before final write.
   - Reduced unnecessary output file creation.

---

## Spark UI Evidence — Slow Pipeline

| Finding | Evidence |
|---|---|
| Main bottleneck | Job 6 took 4.1 min |
| Slowest stage | Stage 11 took 1.1 min |
| Heavy intermediate processing | Stage 11 processed around 1 GiB input and output |
| CSV small-file issue | 2,000 CSV files scanned |
| Large CSV input | CSV scan read around 3.2 GiB |
| Schema inference overhead | CSV read job took 22 sec |
| Join strategy | SQL plan showed multiple `SortMergeJoin` operators |
| Heavy shuffle | Executor showed 2.9 GiB shuffle read and 2.9 GiB shuffle write |
| Aggregation operator | SQL plan showed `HashAggregate` |
| Window operator | SQL plan showed `Window` and `WindowGroupLimit` |
| Sort spill | SQL plan showed sort spill sizes including 2.2 GiB and 168 MiB |
| AQE status | `spark.sql.adaptive.enabled = false` |
| Broadcast status | `spark.sql.autoBroadcastJoinThreshold = -1` |
| Final output | 400 rows, 8 files, 25.6 KiB |
| Total task count | 3,226 tasks |

---

## Spark UI Evidence — Optimized Pipeline

| Finding | Evidence |
|---|---|
| Main query duration | 20 sec |
| Main processing job | Job 6 took 11 sec |
| Slowest stage | Stage 6 took 11 sec |
| Total tasks | 92 tasks |
| Input read | 644.6 MiB |
| Shuffle read/write | 100 MiB / 100 MiB |
| Join strategy | SQL plan showed 3 × `BroadcastHashJoin` |
| Broadcast dimension rows | Funds: 200, Assets: 500,000, FX: 2,890 |
| AQE evidence | SQL plan showed `AQEShuffleRead` |
| AQE coalesced partitions | 200 reduced to 17, 4, and 3 partitions |
| Aggregation operator | SQL plan showed multiple `HashAggregate` operators |
| Window operator | SQL plan showed `Window` and `WindowGroupLimit` |
| Spill | No significant spill; mostly 0.0 B |
| Failed tasks | 0 |
| GC time | 2 sec |
| Output | 24 files across 8 dynamic domicile partitions |

---

## Before vs After Comparison

| Area | Slow Pipeline | Optimized Pipeline | Result |
|---|---|---|---|
| Data format | CSV | Parquet | Faster scan and better pruning |
| Schema handling | Schema inference | Explicit schema | Avoided extra scan |
| Join strategy | SortMergeJoin | BroadcastHashJoin | Reduced shuffle-heavy joins |
| Shuffle | 2.9 GiB read/write | 100 MiB read/write | Major shuffle reduction |
| Skew handling | None | Salt key + two-stage aggregation | Better task distribution |
| Window partition | `domicile` | `domicile`, `holding_date` | Smaller ranking groups |
| AQE | Disabled | Enabled | Runtime partition optimization |
| Output file control | Default write | `coalesce(8)` before write | Better file control |

---

## Key Interpretation

The biggest improvement came from replacing shuffle-heavy `SortMergeJoin` operations with `BroadcastHashJoin` for the dimension joins. In the slow pipeline, Spark had to shuffle and sort large intermediate datasets. In the optimized pipeline, the small dimension tables were broadcast to the executor, allowing the large holdings dataset to avoid expensive shuffle joins.

The second major improvement came from reducing input and shuffle volume. The optimized pipeline read much less data due to Parquet, early filtering, and column pruning. It also reduced shuffle from about 2.9 GiB to around 100 MiB.

AQE further improved execution by coalescing shuffle partitions at runtime. Although `spark.sql.shuffle.partitions` was configured as 200, AQE reduced the actual number of shuffle partitions to smaller counts such as 17, 4, and 3 based on runtime data size.

---

## Key Learnings

- Broadcast joins are one of the highest-impact optimizations for star-schema style joins.
- CSV with schema inference is expensive for large data because Spark must parse text and infer types.
- Parquet improves performance through column pruning, compression, and predicate pushdown.
- Data skew happens when a few hot keys contain most of the records.
- Salting helps split hot keys into smaller groups before aggregation.
- Two-stage aggregation keeps the result correct while improving parallelism.
- Window functions should avoid very low-cardinality partitions when they create huge groups.
- AQE is useful, but it does not replace good data modeling and query design.
- `coalesce()` is useful before final writes when reducing output partitions without a full shuffle.
- Spark UI should be used to validate improvements using real metrics, not assumptions.

---

## Interview Explanation

In the slow baseline, the pipeline read 2,000 CSV files with schema inference, disabled AQE, disabled broadcast joins, and performed shuffle-heavy `SortMergeJoin`, aggregation, and window operations. The main query took 4.1 minutes, executed 3,226 tasks, and produced around 2.9 GiB of shuffle read and write.

In the optimized version, I converted the source to Parquet with explicit schema, applied early filtering and column pruning, broadcasted the small dimension tables, added salting for skewed fund IDs, used two-stage aggregation, improved the window partitioning by adding `holding_date`, enabled AQE, and used `coalesce(8)` before writing. The main query completed in around 20 seconds, tasks dropped to 92, and shuffle reduced to around 100 MiB. The SQL plan confirmed 3 `BroadcastHashJoin` operators and AQE shuffle coalescing.

---

## Final Conclusion

The optimized Spark pipeline achieved a significant performance improvement by reducing input size, avoiding unnecessary shuffle, handling skew, improving window partitioning, and allowing AQE to optimize runtime partitioning. The result was a faster, more stable, and more explainable Spark workload suitable for demonstrating real-world Spark performance tuning.
