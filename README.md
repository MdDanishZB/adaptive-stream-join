# Adaptive Windowed Stream Join

Joins two live streams in Apache Spark, adjusting its settings after every batch, and compares the result with Spark's built-in join on the same data. SPA Lab EL (AI372IA).

## Run the demo

You need Java 17 or 21. Docker is not required.

```bash
./run-demo.sh
```

Open <http://localhost:8080>. The first build downloads Spark, so run it once before demo day; after that it works offline. Starting takes about 20 seconds while Spark warms up.

Press **Ctrl-C** to stop. If port 8080 is busy, use `./run-demo.sh --port 8090`.

## Run it on Hadoop (HDFS and YARN)

This starts a small Hadoop cluster in Docker and runs the same dashboard on it as a YARN application. Open Docker Desktop first, and stop the local demo.

```bash
./run-cluster-demo.sh
```

The first run downloads about 1.5 GB. After that, starting takes about 40 seconds.

| Container | What it runs |
|---|---|
| `master` | HDFS NameNode, YARN ResourceManager |
| `worker1`, `worker2` | HDFS DataNode, YARN NodeManager and one 2-core Spark executor each |
| `demo` | Spark driver and dashboard |

- Dashboard: <http://localhost:8080>
- YARN: <http://localhost:8088> shows the running application
- HDFS: <http://localhost:9870> → Utilities → Browse the file system → `/stream-join` shows Spark's checkpoints, join state and the controller's plans

Stop the cluster with:

```bash
./run-cluster-demo.sh stop
```

Batches hold 2 seconds of data here instead of 1, for both joins, because HDFS and YARN add a fixed cost to every batch.

**Which one to present?** The local demo is smoother and faster. The cluster demo proves the HDFS and YARN part, and its guided run takes about 4 minutes. A good order is the local demo first, then the cluster with its YARN and HDFS pages.

## Guided demo (about 3 minutes)

Click **Start guided demo**. Captions on screen explain each step.

| Step | What happens | What to point at |
|---|---|---|
| 1. Steady load | Normal input | Green tick: both outputs are identical. Ours holds about 40% fewer tuples by the end |
| 2. Hot key | One key gets 38% of stream R | Work per partition: one tall orange bar, level blue bars |
| 3. Burst | Four times the input | The baseline crosses the "keeping up" line; ours stays under it |
| 4. Splitting switched off | Same burst, our splitting off | Our tall bar comes back, and we still lead. Batch time rises a little in some runs and not in others |
| 5. Late data | 30% of tuples arrive late | The baseline settles near 94% of matches. Ours dips slightly at first (98% in its worst batch, 97% on the cluster) and returns to 100% |

Afterwards, use the sliders to take requests from the audience.

### Before you present
- Plug the laptop in and close other apps. It has no fan, so a hot laptop gives slower, noisier numbers.
- Run the guided demo once as a rehearsal.

### If the live demo fails

This plays a recorded live run in the same dashboard, clearly labelled as a recording, without starting Spark:

```bash
./run-demo.sh --replay recordings/guided-demo.tsv
```

For the cluster run, which then needs no Docker either:

```bash
./run-demo.sh --replay recordings/cluster-demo.tsv
```

Every live session is also recorded in `.runtime/recordings/`.

## Questions you may get

**Is this real Spark?** Yes. Both joins are Structured Streaming queries, and the numbers come from their actual batches. "Open Spark UI" shows the jobs.

**Is it running on a cluster?** Both ways work. `./run-demo.sh` uses Spark's local mode. `./run-cluster-demo.sh` runs it on HDFS and YARN with two workers. Those workers are containers on one laptop, so it shows the software working on a cluster, not the speed of separate machines.

**Where does the input come from?** A generator in the Spark driver, so that rate, skew and lateness can be changed live. It is not read from HDFS or Kafka.

**Is the comparison fair?** Both joins get the same tuples, cores, partitions, state store and sink. They run one after the other, so they never compete for the CPU, and swap order every batch.

**Where does the speed come from?** Mostly from how our operator stores its data: it keeps compact blocks in one store, while Spark's join uses several. Hot-key splitting reliably evens out the partitions, but its effect on batch time is small and varies between runs. Step 4 shows the two apart.

**How do you know the output is right?** A separate calculation finds the true result for every batch. The count and a fingerprint of all pairs must match exactly.

**What are the downsides?** Waiting longer for late tuples means holding more data: about 80% more than the baseline in step 5. A few matches are still lost in the first seconds after data turns late.

**How does it handle late tuples?** Spark's join rejects any tuple behind its limit. Ours accepts it if anything still held could match it, because partners are kept for the whole window. Lateness tuning then decides how much longer to keep them.

## How it works

1. The **router** drops tuples that are too late to match anything, samples keys, and sends each tuple to its group. Hot keys are spread over several groups.
2. The **join** stores each group's tuples in time blocks (panes) and matches new tuples against them.
3. After each batch, the **controller** sets the next batch's lateness, pane size and key splits.

| Folder | Contents |
|---|---|
| `core/` | Join logic, routing, controller and data generator, without Spark |
| `spark-jobs/` | Both joins as Spark queries |
| `demo/` | Dashboard and its server |
| `docker/` | The Hadoop cluster |
| `recordings/` | Backup recordings |

See [BUILD_PLAN.md](BUILD_PLAN.md) for the design and what comes next.

## Tests

```bash
./sbt test
```

They compare the join with a brute-force join on 1,000 random inputs, half of them with late data, and check every batch of both Spark queries against the true result.
