# Build Plan: Adaptive Windowed Stream Join on Spark

Source: `spa_el.pdf` (SPA Lab EL, AI372IA, 8 slides). Slide numbers are cited where a requirement comes from the deck. Anything marked **(added)** is a decision made in this plan, not something the deck says.

**Hardware decision:** everything, including the final benchmarks, runs on one MacBook Air (M4, 16 GB). Sections 3 and 9 are designed around its limits.

## 0. Status: demo prototype first

The priority is a prototype with a UI that is ready to demo. It is built and runs with `./run-demo.sh`, or on HDFS and YARN with `./run-cluster-demo.sh`; see [README.md](README.md).

| Part | State |
|---|---|
| Adaptive join on `flatMapGroupsWithState`: panes, hot-key splitting, lateness tuning, controller | Built and tested |
| Baseline: Spark's built-in stream-stream join | Built and tested |
| True result computed alongside, every batch checked against it | Built and tested |
| Live dashboard, five-step guided demo, backup recording | Built |
| HDFS and YARN (Docker cluster, two workers) | Built. Guided demo run on it; every in-order batch matched the true result |
| Kafka | Not started, and not in the deck. Input comes from a generator in the driver |
| Real dataset, benchmark harness, scaling runs | Not started |

**Changes from the original plan, based on measurements on this laptop:**

- **State store:** Spark's default store is used for both systems, not RocksDB. RocksDB made the baseline up to twice as slow and ours no faster, so it would have flattered our operator.
- **S is mildly skewed** (one fifth of R's exponent) instead of uniform. With uniform S, splitting made no measurable difference to batch time.
- **Cluster size:** two workers with one 2-core executor each, not four 1-core executors. Docker has 7.7 GB on this laptop and the cluster used about 5.5 GB. The scaling test will need smaller executors.
- **Clean-up timers:** the controller's watermark is passed to Spark as a column, so Spark's own event-time timers follow it.

**What the measurements say (median batch time, Zipf 1.5 on R, 4 cores):**

| Input per stream | Baseline | Ours, splitting off | Ours, splitting on |
|---:|---:|---:|---:|
| 5,000/s | 475 ms | 217 ms | 244 ms |
| 10,000/s | 714 ms | 309 ms | 348 ms |
| 20,000/s | 1,920 ms | 632 ms | 441 ms |

Each figure comes from one short run, so treat it as a guide, not a benchmark result.

**On HDFS and YARN** (one guided run, 2-second batches, median batch time):

| Step | Baseline | Ours |
|---|---:|---:|
| Steady load | 1,104 ms | 642 ms |
| Hot key | 2,053 ms | 641 ms |
| Burst, 20,000/s | 3,099 ms | 836 ms |
| Burst, splitting off | 4,067 ms | 1,327 ms |

Timings vary much more here than in local mode. In an earlier run with 1-second batches, ours was no faster with splitting on than off, so the effect of splitting on the cluster still needs repeated runs.

**Late data, fixed.** The first version rejected every tuple behind the watermark, as Spark does. Because lateness falls to about 0.5 s in calm periods, it lost many matches when data first turned late. A tuple is now accepted if anything still held could match it. Whole 50-second late-data step of the guided demo:

| | Baseline | Ours before | Ours now |
|---|---:|---:|---:|
| Matches found, local | 96.2% | 96.4% | 99.7% |
| Matches found, cluster | 97.2% | 94.9% | 99.3% |
| Tuples held at the end, local | 194K | 348K | 348K |

This gain comes from the acceptance rule, not from adapting, so the ablation must include a version with lateness tuning off.

**Effect of splitting on time:** in the latest local run, the burst took 516 ms with splitting and 519 ms without. On the cluster, both runs with 2-second batches were faster with splitting (938 against 1,234 ms, then 836 against 1,327 ms), but the steps are not directly comparable: the one without splitting runs second, with more data already held. It balances partitions every time, but a time saving is not yet established.

Two conclusions matter for the report:

1. **Most of the speed lead comes from how our operator stores state, not from adapting.** Always show the "adaptation off" version next to the other two.
2. **Splitting evens out the partitions, but its time saving is small and not consistent.** Its extra copies cost about as much as it saves. Repeated runs must settle this.

The Phase 2 decision gate is passed: the custom operator is faster than the baseline, so the `transformWithState` fallback is not needed for now.

## 1. What we are building

Two streams, R and S, are joined on a key when their timestamps are close together. Spark's built-in join does this with settings fixed at deployment. We build a second version that adjusts its settings after every micro-batch, then compare the two fairly.

The project has four parts:

1. **A workload generator** with controllable rate, key skew and disorder, plus one real dataset (slide 7).
2. **The baseline**: Spark's built-in stream-stream join with a fixed window and watermark (slide 7).
3. **The adaptive join**: a custom stateful operator with adaptive panes, hot-key spreading, lateness tuning and a feedback controller (slide 6).
4. **A benchmark harness** measuring throughput, latency, resource use, scalability and result quality (slide 8).

### The exact join

The deck does not define the window precisely, so we fix it here **(added)**:

> Output `(r, s)` when `r.key = s.key` and `|r.ts − s.ts| ≤ W`. Default `W = 10 s`.

This is a sliding window around each tuple. Spark's built-in join supports it directly as a time-range condition, and both systems will use the same `W`.

### Success criteria

| # | Criterion | How it is checked |
|---|---|---|
| 1 | On in-order data, the adaptive output is identical to the baseline | Same set of `(r.id, s.id)` pairs, no duplicates |
| 2 | Under disorder, completeness is at least 99% of the true result | Compared with an offline batch join |
| 3 | Throughput, latency, CPU, memory and shuffle are reported for both systems | Same cluster, data, window and sink |
| 4 | Scaling is reported for 1, 2 and 4 executors on one machine | Speed-up and efficiency, shown next to a hardware reference line |
| 5 | Each adaptive feature's contribution is shown separately | Ablation runs |

"Adaptive beats baseline" is a **hypothesis, not a criterion**. A custom operator can lose to Spark's built-in join on easy workloads (see Risk 1), and reporting where that happens is a valid result.

## 2. Points in the deck that need tightening

These came up while checking the deck against Spark's source and documentation. Settle them before coding, because a reviewer may ask about them.

| Deck says | Issue | What we do |
|---|---|---|
| Panes "limit state held in memory" (slide 6) | Spark's baseline already evicts expired rows individually. Panes cannot hold fewer *live* tuples than that. | Claim that panes make eviction and lookup cheaper and cap our own leftover state. The real state saving comes from **lateness tuning**. |
| Allowed lateness is tuned at runtime (slide 6) | `withWatermark` takes a fixed delay when the query is defined. | The operator keeps its **own logical watermark**, supplied by the controller. |
| Partitions are tuned at runtime (slide 6) | The number of state partitions is fixed once a checkpoint exists. | Keep the partition count fixed and **split hot keys** into sub-keys ("salts"). |
| Use `flatMapGroupsWithState` (slide 7) | It works, but Spark 4 calls it legacy; `transformWithState` replaces it. It also rewrites a group's whole state on each update. | Start with it, as the deck says. Use Spark 4 so the replacement is available if needed. |
| Skewed keys on two streams (slide 7) | If **both** streams are strongly skewed, the output explodes (table below). | Main skew tests use skewed R and uniform S. |
| Streams generated at a controllable rate (slide 7) | No transport is named. | Use **Kafka (added)** for replay, backlog measurement and arrival timestamps. |

The default workload is sized for the laptop: **5,000 tuples/s per stream, 25,000 keys, `W = 10 s`, 8 partitions**. Its expected output is:

| Zipf skew | Matches/s, both streams skewed | Matches/s, only R skewed | Share of R held by the hottest key |
|---:|---:|---:|---:|
| 0 | 20,000 | 20,000 | ~0% |
| 0.5 | 54,000 | 20,000 | 0.3% |
| 1.0 | 7.2 million | 20,000 | 9.3% |
| 1.2 | 28 million | 20,000 | 20.3% |
| 1.5 | 89 million | 20,000 | 38.5% |

Skewing only R still overloads partitions, which is the problem we want to show, while keeping output size constant.

Also check slide 1: the third USN reads `1R23CD053`, while the other two start with `1RV23CD`. It looks like a missing "V".

## 3. Technology choices

| Item | Choice | Reason |
|---|---|---|
| Spark | 4.0.5 | Has both `flatMapGroupsWithState` and `transformWithState` |
| Language | Scala 2.13, sbt | `flatMapGroupsWithState` is a Scala/Java API |
| Java | 17 for Spark (21 is fine for local tests) | Spark 4.0 supports 17 and 21; Java 21 is already on this Mac |
| Hadoop | 3.4.3, HDFS + YARN | Required by slide 7; close to Spark 4.0.5's 3.4.1 client |
| Kafka | 3.9 line | Matches Spark 4.0.5's Kafka client (3.9.1) |
| State store | Spark's default for **both** systems | Fastest choice for the baseline, so the comparison is fair (see section 0) |
| Analysis | Python: pandas, matplotlib | Charts for the report |

**Version lock:** we read the current batch ID from an internal Spark property (`streaming.sql.batchId`). Pin the Spark version and cover this with a test.

### Where it runs: one laptop

| Limit | Effect | What we do |
|---|---|---|
| 16 GB RAM | The whole cluster and macOS share it | Give Docker 11 GB and use the budget below |
| 4 performance cores, 6 efficiency cores | Core speeds differ, and we cannot choose which core a container gets | Stop at four 1-core executors; measure a hardware reference line (section 9) |
| No fan | Long runs heat up and slow down | Short runs, cooldowns and a speed check before each run |
| One disk, no real network | Shuffle is cheaper than on a real cluster | State this as a limitation |

**Use two modes:**

- **Daily work:** Spark `local[4]` with `MemoryStream` or files. No Docker needed, so each teammate can develop on their own machine.
- **Integration and benchmarks:** the Docker cluster, always on the same laptop.

**Cluster layout:** one master container (NameNode, ResourceManager), two worker containers (DataNode, NodeManager, up to two executors each) and one Kafka broker. This still runs real HDFS and YARN with separate executor processes, as slide 7 requires.

| Part | Memory target |
|---|---:|
| 4 executors × (1 GB heap + 0.5 GB overhead for off-heap use) | 6.0 GB |
| 6 Hadoop daemons × about 0.35 GB | 2.1 GB |
| Kafka | 0.7 GB |
| Spark driver and YARN application master | 1.5 GB |
| **Total** | **10.3 GB** |

These are starting targets, not measurements; Phase 0 must confirm them. If memory is short, cut the executor heap before cutting executors.

**Setup notes:**

- The official `apache/hadoop` Docker images are amd64 only. On this ARM Mac, build our own image from `hadoop-3.4.3-aarch64.tar.gz`.
- Put two JDKs in the image: 11 for the Hadoop daemons and 17 for Spark, selected with `spark.yarn.appMasterEnv.JAVA_HOME` and `spark.executorEnv.JAVA_HOME`.
- Set HDFS replication to 1 and turn off YARN's virtual-memory check (`yarn.nodemanager.vmem-check-enabled=false`).
- Run the generator directly on macOS, outside Docker's memory limit.
- Keep the Spark history server off during benchmarks and open it afterwards.

## 4. Architecture

```
 Generator / dataset replayer
        │  (R and S, with arrival time)
        ▼
   Kafka topics R, S ─────────────┬───────────────────────────┐
                                  ▼                           ▼
                        BASELINE                     ADAPTIVE
                        built-in join                1. Router: late check, hot-key
                        fixed window                    split, sampling
                        fixed watermark              2. groupByKey(key, salt)
                                  │                  3. flatMapGroupsWithState:
                                  │                     pane store + probe
                                  ▼                           ▼
                        ┌──────── same foreachBatch sink ───────┐
                        │ latency histogram, match count / pairs│
                        └───────────────────────────────────────┘
                                                              │ batch N stats
                                                              ▼
                                                    Feedback controller
                                                              │ writes plan N+1
                                                              ▼
                                              HDFS: plans/<runId>/<batchId>.json
                                                  (read by batch N+1 tasks)
```

HDFS also holds checkpoints, the real dataset, join output and metrics logs.

### How settings reach the next batch

This is the part most likely to go wrong. Spark's listener events arrive asynchronously, so a controller driven by them could update settings halfway through a batch. Different tasks would then use different settings and lose matches.

Instead:

1. The driver-side `foreachBatch` function runs batch N to completion.
2. Still inside that function, the controller reads batch N's statistics and writes the plan for batch N+1 to HDFS.
3. Only then does the function return, so batch N+1 cannot start before its plan exists.
4. Tasks look up the plan by batch ID and cache it. A missing plan **fails the task**; tasks never guess.
5. Plans are written once. After a crash, a replayed batch uses the same plan as before.

Spark listeners are still used for metrics logging (slide 7), just not for control.

## 5. Detailed design

### 5.1 Data model

```scala
case class Event(stream: Byte, id: Long, key: Long, ts: Long, arrival: Long, payload: Array[Byte])

case class GroupKey(key: Long, salt: Int)

case class Routed(e: Event, routeVer: Long, probeVer: Long, store: Boolean)

case class Pane(minTs: Long, maxTs: Long, ids: Array[Long], ts: Array[Long],
                arrivals: Array[Long], vers: Array[Long])

case class JoinState(rPanes: Vector[Pane], sPanes: Vector[Pane])

case class Plan(batchId: Long, watermark: Long, latenessMs: Long, paneMs: Long,
                routing: Seq[RouteVersion])                 // current + still-live versions

case class RouteVersion(ver: Long, hotKeys: Map[Long, Int], maxTs: Long)   // key -> salt count
```

Every event has a unique `id`, so results can be compared exactly. `arrival` is the Kafka timestamp and is used for latency.

### 5.2 Baseline

```scala
val r = streamR.withWatermark("rTs", fixedLateness)
val s = streamS.withWatermark("sTs", fixedLateness)
r.join(s, expr(s"rKey = sKey AND sTs BETWEEN rTs - INTERVAL $W SECONDS AND rTs + INTERVAL $W SECONDS"))
```

### 5.3 Adaptive panes

- Each group stores tuples in small time blocks (panes), each recording its minimum and maximum timestamp.
- **Lookup:** skip panes that cannot overlap the window, then check exact timestamps in the rest.
- **Eviction:** drop a whole pane once `maxTs + W < watermark`.
- **Size rule:** `paneMs = clamp(C / λ, 250 ms, W/2)`, rounded down to a power-of-two multiple of 250 ms. `λ` is the smoothed arrival rate per stream and `C` is a target tuple count, initially 10,000. At the default 5,000/s this gives 2 s; in a 4× burst (20,000/s) it gives 500 ms.

A pane can keep expired tuples for up to about `paneMs`, so leftover state is roughly `λ × paneMs ≈ C` per stream. It stays near-constant as the rate rises, until the 250 ms floor is reached.

Pane size **cannot change results**, because the exact timestamp check always runs. A new size applies only to newly created panes.

### 5.4 Skew-aware partitioning

**Finding hot keys:** the router samples about 1% of R tuples and keeps a small top-k counter per partition. The controller merges them.

**Splitting them:** a key with load share `p` gets the smallest power-of-two salt count `n` such that `p / n ≤ 0.25 / partitions`, up to the number of partitions (8). Each R tuple of a hot key goes to **one** salt. Each S tuple of that key is **copied to all** its salts. Normal keys have one salt and no copies.

**Placing the salts:** two salts of one key can hash to the same partition, which wastes the split. Choose each key's salt IDs in advance so that they land on different partitions, always in the same order, with salt 0 first. The rule below is unaffected, because it only uses a salt's position in that list.

**Changing the split safely:** this is the hardest correctness problem in the project. If a key goes from 1 salt to 4, older S tuples exist only at salt 0, so new R tuples sent to salts 1–3 would miss them. The rule is:

| Tuple | Where it goes | What it does |
|---|---|---|
| R, arriving under version `v` | Salt `hash(id) mod n_v` | Stored there; compared with S tuples stored under `v` |
| | Also, for each older live version `u`: salt `hash(id) mod n_u` | Not stored; compared only with S tuples stored under `u` |
| S, arriving under version `v` | All salts up to the largest `n` of any live version | Compared with every R tuple stored there |
| | Salts `0 … n_v − 1` | Also stored there, tagged with `v` |

Within a batch, each group processes R first (compare with old S, then store), then S (compare with all R, then store). Every pair is then produced exactly once.

A version is dropped when `maxTs + W < watermark`. Limit routing changes to about one per window length so that few versions are live together.

> **Checked so far:** a small Python simulation of this rule, on in-order data with random batch sizes and frequent split changes, matched a brute-force join in 1,000 of 1,000 runs with no duplicates. Changing the split without versions was wrong in all 1,000. This tests the logic, not the Spark implementation, so Phase 3 repeats it as property tests.

**Partition count matters on four cores.** A skewed key only slows a batch when its partition takes longer than everything else spread over the cores. I estimated batch time on 4 cores with 25,000 keys, where 1.00 is perfect balance:

| Zipf skew on R | 48 partitions, no splitting | 8 partitions, no splitting | 8 partitions, splitting | Largest possible gain at 8 |
|---:|---:|---:|---:|---:|
| 0 | 1.01 | 1.01 | 1.01 | none |
| 1.0 | 1.04 | 1.25 | 1.15 | 1.09× |
| 1.2 | 1.17 | 1.36 | 1.17 | 1.16× |
| 1.5 | 1.59 | 1.76 | 1.14 | 1.54× |

What this means for the project:

- **Use 8 partitions** (two per core). Fewer stateful tasks also suit a small machine.
- **Test up to Zipf 1.5.** At 1.0 the possible gain is small enough to be lost in noise.
- **Expect at most about 1.5×** from splitting on this laptop. A larger result probably means a measurement error.
- **Repeat one skew test with 16 partitions**, to show that 8 was not chosen to make the baseline look bad.

This is a simple model: each input tuple and each match costs one unit. Real costs will differ.

### 5.5 Lateness tuning

- The router measures each tuple's delay behind the newest timestamp in its stream, **including tuples that will be dropped as late**. Otherwise the controller could never see that its setting is too low.
- **Rule:** `L = clamp(1.2 × p99.5 of delay over the last 10 batches, 0.5 s, 30 s)`.
- Raise `L` immediately; lower it by at most 20% per batch.
- **Logical watermark:** `max(previous, min(maxTs_R, maxTs_S) − L)`. It never moves backwards.
- A tuple is held, and accepted, while `ts + W ≥ watermark`. Tuples behind the watermark can therefore still match partners in memory. Raising `L` only helps from then on, because evicted tuples are gone.

State is approximately `2λ(W + L)` tuples. At 5,000/s with `W = 10 s`, lowering `L` from 10 s to 2 s reduces it from 200,000 to 120,000 tuples, a **40% reduction**. This is the main memory hypothesis to test.

### 5.6 The stateful operator

```
for each group (key, salt) in batch N:
    plan  = PlanCache.get(batchId)
    state = existing state, or empty
    drop panes where maxTs + W < plan.watermark
    for r in batch R tuples: probe S panes; if r.store, add to R panes
    for s in batch S tuples: probe R panes; if s.store, add to S panes
    if state is empty: remove it
    else: save it and set a processing-time timeout
```

The timeout matters because Spark only calls the function for groups with new data or an expired timeout. Without it, keys that go quiet would hold state forever. The probe step also ignores logically expired tuples, so the timing of cleanup never affects results.

### 5.7 Feedback controller

A pure function, so it can be tested without Spark:

```scala
def next(history: Seq[BatchStats], current: Plan, cfg: Config): Plan
```

| Input from batch N | Setting it drives |
|---|---|
| Arrival rate per stream | Pane size |
| Sampled key counts, busiest ÷ mean partition load | Hot keys and salt counts |
| Delay percentiles | Lateness and watermark |
| Batch duration, executor memory | Guard rules below |

Guard rules:

- **Dead band:** ignore changes under 25%, so settings do not oscillate.
- **Overload:** if batch duration exceeds the trigger interval for 3 batches, re-check skew first, then double `C` for larger panes.
- **Completeness comes first:** never lower `L` below the measured delay target to gain speed. A `latency-first` mode can be an optional extra.
- **Log everything:** each plan records the inputs and the reason for each change. This log becomes the adaptation timeline chart.

### 5.8 Shared sink

Both systems use the same `foreachBatch` sink, in one of two modes:

- **Benchmark:** count matches grouped by 10 ms arrival bucket. This forces the full join and gives exact latency without writing every match.
- **Correctness:** write `(r.id, s.id)` to an HDFS folder named by batch ID, with overwrite.

Run only **one action** per batch, or persist first; otherwise Spark can reload and recompute state. `foreachBatch` is at-least-once, so overwriting by batch ID is what prevents duplicates after a restart.

## 6. Repository layout

```
spa-el/
├── BUILD_PLAN.md
├── build.sbt
├── core/            pure Scala, no Spark: workload, panes, routing, controller (built)
├── spark-jobs/      baseline join, adaptive join, sink, plan store (built)
├── demo/            dashboard and its server (built)
├── recordings/      backup recordings of the guided demo (built)
├── generator/       synthetic generator, dataset replayer
├── docker/          Hadoop/Spark image, compose.yaml, config (built)
├── bench/           experiment YAML files, runner, offline oracle join
├── analysis/        metrics loader, charts
├── results/         raw metrics per run, with config and git commit
└── report/          report, final slides, demo script
```

Keeping `core/` free of Spark matters most: the difficult logic can then be tested in seconds.

## 7. Build phases

### Phase 0: Setup
- [ ] Initialise git, sbt modules, formatting and unit-test setup
- [ ] Build the ARM Hadoop/Spark image; start HDFS, YARN and Kafka in Docker
- [ ] Run a sample Spark job on YARN that reads Kafka and writes HDFS
- [ ] Measure memory with 4 executors running; adjust the budget in section 3
- [ ] Write the speed check: a fixed CPU-heavy job, timed on a cool laptop

**Done when:** one command starts the cluster, the sample job succeeds with 4 executors, and nothing is killed or swapping.

### Phase 1: Generator, baseline and oracle
- [ ] Generator with rate, Zipf skew per stream, key count, disorder (share and delay distribution), burst schedule and a fixed random seed
- [ ] Baseline join and shared sink
- [ ] Offline batch join that produces the true result

**Done when:** baseline output equals the oracle on in-order data, and the generator's measured rate, skew and disorder match its settings.

### Phase 2: Static custom operator (decision gate)
- [ ] Pane store, probe, eviction and timeout, with **fixed** settings and no splitting
- [ ] Equality tests against the oracle
- [ ] Early speed comparison against the baseline on a uniform workload

**Decision gate:** if the static operator reaches less than about 70% of baseline throughput, profile it. If rewriting whole group state is the cause, move to `transformWithState` with one map entry per pane, so only changed panes are written. Decide this before adding adaptivity.

### Phase 3: Adaptive features
Add one at a time, each behind its own on/off flag:
- [ ] Plan store and batch-synchronous delivery
- [ ] Adaptive panes
- [ ] Lateness tuning and logical watermark
- [ ] Hot-key detection and versioned splitting
- [ ] Controller guard rules and decision log

**Done when:** the output still equals the oracle on in-order data with every flag on and settings changing often.

### Phase 4: Metrics and harness
- [ ] Query listener: batch duration, input rate, processed rate, state size
- [ ] Spark listener: executor CPU time, peak memory, shuffle bytes, per-task load
- [ ] Runner that takes a YAML file, resets topics and checkpoints, runs, and saves metrics

**Done when:** one command runs an experiment from start to finish and produces a chart.

### Phase 5: Experiments
- [ ] Pilot runs to confirm the 5,000/s default and measure run-to-run variation
- [ ] Freeze the code and tag the commit
- [ ] Run the matrix in section 9

### Phase 6: Report and demo
- [ ] Charts, results analysis and limitations
- [ ] Final slides, report and live demo

### Splitting the work between three people

| Workstream | Owns | Phases |
|---|---|---|
| A: Platform and data | Docker cluster, speed check, generator, dataset, runner | 0, 1, 4 |
| B: Join engine | Baseline, pane store, operator, routing | 1, 2, 3 |
| C: Control and evaluation | Controller, lateness, oracle, metrics, charts | 1, 3, 4, 5 |

After Phase 1, A can build the harness while B builds the operator and C builds the controller against recorded statistics. Agree on the `Plan` and `BatchStats` types first, since all three depend on them. Everyone should be able to explain section 5.4.

## 8. Testing

| Level | What is tested |
|---|---|
| Unit | Pane eviction and lookup boundaries (exactly `W` apart), watermark never decreasing, controller clamps and dead band |
| Property-based | Random batches, pane sizes and split changes must match a brute-force join with no duplicates |
| Spark local | `MemoryStream` runs: adaptive = baseline = oracle on in-order data |
| Recovery | Kill the query mid-run and restart; output must be unchanged |
| Idle keys | State returns to zero after input stops and the watermark passes |
| Plan delivery | Every task in a batch uses the same plan; a missing plan fails loudly |
| Long run | 30 minutes at a moderate rate; memory stays flat |

For the idle-key test, send a few late heartbeat tuples on other keys so that the watermark advances.

## 9. Evaluation

### Systems compared

| Name | Description |
|---|---|
| **B** | Built-in Spark join, fixed settings |
| **S** | Our operator with adaptation switched off **(added)** |
| **A** | Our operator, fully adaptive |

S is essential. Comparing only A and B would mix the effect of *adapting* with the effect of *using a different operator*.

### Metrics

| Metric (slide 8) | Definition |
|---|---|
| Throughput | **Drain test:** load Kafka first, give every batch the same 2 s of event time, and measure input tuples and matches processed per second. Confirm with a paced run that this rate is sustained without a growing backlog. |
| Latency | **Paced test** at a fixed input rate: batch completion time minus the later arrival time of the two tuples; report p50, p95 and p99 |
| Resources | CPU time, peak memory and shuffle bytes per executor |
| Scalability | Speed-up `T(n)/T(1)` and efficiency `speed-up / n`, where `T` is drain-test throughput |
| Result quality | Exact match on in-order data; under disorder, share of the oracle's pairs produced |

The drain test replaces a search over many input rates. It needs far fewer runs, and every system processes identical batches, which reduces noise.

### Experiments

| # | Experiment | Type | Settings | Runs |
|---|---|---|---|---:|
| E1 | Throughput and skew | Drain | Zipf 0, 1.0, 1.5 on R × 3 systems × 3 repeats | 27 |
| E2 | Latency | Paced | 50% and 80% of B's throughput × 3 systems × 3 repeats | 18 |
| E3 | Disorder | Paced | Heavy, changing × (B with lateness 2, 10 and 30 s, and A) × 3 repeats | 24 |
| E4 | Scaling | Drain | 1, 2, 4 executors × (B, A) × 3 repeats | 18 |
| E5 | Ablation, with burst, skew and changing disorder together | Paced | B, S, A, and A without panes / splitting / lateness tuning × 3 repeats | 18 |
| E6 | Real dataset | Drain | 3 systems × 3 repeats | 9 |
| | **Total** | | | **114** |

Allow about 7.5 minutes per run: 1 for setup, 1.5 for warm-up, 3 measured and 2 for cooldown. That is roughly **14 hours** of unattended time, so two nights. The 16-partition check adds 6 short runs (B and A at Zipf 1.5).

Warm-up must last longer than `W + L` so that state is full. With `L = 30 s` that is 40 s, so 90 s is enough.

### Running benchmarks on this laptop

1. Plug in, turn off Low Power Mode, close other apps, and keep the lid open on a hard surface.
2. Prevent sleep with `caffeinate -dims` while the runner is active.
3. Before each run, do the speed check. If it is more than 5% slower than the cool reference, wait and retry.
4. Run systems in interleaved blocks (B, S, A, then a new random order), never all of one system first. Slow drift then affects each system equally.
5. Repeat the speed check after each run. Discard and rerun if the laptop slowed during it.
6. Make the runner resumable, so that a crash overnight costs one run.

### What the scaling results can claim

Run a simple CPU-heavy Spark job with no join at 1, 2 and 4 executors. Its speed-up is the **hardware reference line**: the most this laptop can give. Report B and A against that line as well as against ideal scaling.

Describe the result as *scaling across executors on one machine*. Do not claim scaling across a cluster of machines, since there is no real network cost. The code runs on YARN, so it could move to a larger cluster without redesign.

### Keeping the comparison fair
- Same partitions, executors, state store, trigger interval, sink and input seed for every system.
- Test the baseline at several lateness values, so that A is not compared with one badly chosen setting.
- Discard warm-up and show the spread across repeats. If two systems' ranges overlap, do not claim a winner.
- Report losses as well as wins.

### Hypotheses

| Workload | Expected result |
|---|---|
| Uniform keys, in order | A is equal to or slower than B (custom operator overhead) |
| Zipf 1.0 on R | Little difference; the possible gain is only about 1.09× |
| Zipf 1.5 on R | A is faster, by at most about 1.5×, with lower tail latency |
| Heavy, steady disorder | A holds less state than B at 30 s lateness, at similar completeness |
| Changing disorder | A stays near 99% completeness; B at 2 s lateness loses matches |
| Burst | A recovers faster if the burst creates overloaded partitions |

### Real dataset

**NYC taxi trip records (High Volume For-Hire)**, published by the city as Parquet. January 2024 is a 473 MB file.

- **R:** drop-offs, as (zone, drop-off time). **S:** pick-ups, as (zone, pick-up time).
- **Question answered:** which pick-ups happen in the same zone within a minute of a drop-off, as a sign of quick driver reuse?
- **Why it fits:** two real event streams, a shared key, and busy zones that create natural skew.
- **Caution:** both streams are skewed, so count matches with a batch job first, then choose `W` and the time range.
- Confirm the column names and timestamp precision when loading the file; only its availability and size have been checked.
- Use one week or less, to suit the laptop.
- Replay faster than real time. `W` stays in event time, while lateness is measured on the replayed event-time scale.

### Charts for the report
1. Throughput by system and skew
2. Latency percentiles against input rate
3. Load per partition, before and after hot-key splitting
4. State size against completeness for each lateness setting
5. Adaptation timeline: rate, pane size, lateness and salts during a burst
6. Speed-up and efficiency against executors, with the hardware reference line
7. Ablation bars

## 10. Risks

| # | Risk | Likelihood | Response |
|---|---|---|---|
| 1 | Custom operator is slower than the built-in join because it rewrites whole group state | High | Phase 2 decision gate; move to `transformWithState` |
| 2 | Changing hot-key splits loses or duplicates matches | Medium | Versioned rule in 5.4; property tests; batch-synchronous plans |
| 3 | Laptop slows down when hot and distorts results | High | Speed checks, cooldowns, interleaved runs |
| 4 | Output explodes under skew | High if ignored | Skew only R; estimate match counts before each run |
| 5 | Controller oscillates | Medium | Dead band, slow decrease, limited routing changes |
| 6 | Copying S tuples costs more than splitting saves | Medium | Split only hot keys; cap salts at 8; report shuffle bytes |
| 7 | One stream stops and blocks the watermark | Low | Document it; both systems use the slower stream's watermark |
| 8 | Containers run out of memory | High | Confirm the budget in Phase 0; lower the rate or key count before dropping executors |
| 9 | Reviewers question "distributed" results from one laptop | High | Show separate executors on YARN, use the reference line, state the limits openly |
| 10 | Gains are too small to see | Medium | Zipf 1.5, 8 partitions, 3 or more repeats; rely on state size and completeness results too |

## 11. If time runs short

**Must have:** generator, baseline, static operator, lateness tuning, hot-key splitting, controller, correctness tests, E1, E3 and E5.

**Should have:** adaptive pane sizing, latency runs (E2), scaling (E4), real dataset (E6).

**Optional:** splitting both streams for keys that are hot on both sides, `latency-first` mode, live dashboard.

Adaptive pane *sizing* comes second because it is likely to have the smallest effect on results. Panes themselves are still needed by the operator.

## 12. Final demo

Use the dashboard's guided demo, about 3 minutes long. The script and backup steps are in [README.md](README.md).

## 13. Deck coverage

| Deck requirement | Slide | Section |
|---|---:|---|
| Adaptive panes | 6 | 5.3 |
| Skew-aware partitioning from sampled counts | 6 | 5.4 |
| Feedback controller per micro-batch | 6 | 4, 5.7 |
| Lateness tuning | 6 | 5.5 |
| Output matches baseline on in-order data | 6 | 8, 9 |
| Spark Structured Streaming, HDFS, YARN | 7 | 3, 4 |
| Synthetic streams and real dataset | 7 | Phase 1, 9 |
| Built-in join baseline | 7 | 5.2 |
| `flatMapGroupsWithState` operator | 7 | 5.6 |
| Listener metrics | 7 | Phase 4 |
| Increasing executors | 7 | 9 (E4) |
| Throughput, latency, resources, scalability, quality | 8 | 9 |

## 14. Decisions needed from the team

1. **Benchmark laptop (decided):** one laptop only, always the same one.
2. **Deadline:** this plan orders the work but sets no dates. With a submission date, use section 11 to set the cut-off.
3. **Spark version:** does the lab require Spark 3.x? The main design still works there, but the `transformWithState` fallback does not.

## References

- [Structured Streaming guide: APIs, `foreachBatch`, watermarks](https://spark.apache.org/docs/4.0.1/streaming/apis-on-dataframes-and-datasets.html)
- [Structured Streaming guide: settings that cannot change after a checkpoint](https://spark.apache.org/docs/4.0.1/streaming/additional-information.html)
- [Spark `transformWithState` guide](https://spark.apache.org/docs/latest/streaming/structured-streaming-transform-with-state.html)
- [Databricks: state repartitioning](https://docs.databricks.com/aws/en/structured-streaming/state-repartitioning)
- [NYC TLC trip record data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- Papers: Handshake Join (SIGMOD 2011), BiStream (SIGMOD 2015), PECJ and CoStream (SIGMOD 2024), as cited on slides 3 and 4
