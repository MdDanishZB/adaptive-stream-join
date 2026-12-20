package awj.spark

import java.nio.file.Files

import awj.core._
import org.apache.spark.TaskContext
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

/** Runs the real Spark queries and compares every batch with the true result. */
class JoinSystemsSpec extends AnyFunSuite with BeforeAndAfterAll {
  private val P      = 4
  private val start  = 1767225600000L
  private val cfg    = JoinConfig(windowMs = 4000, partitions = P, fixedLatenessMs = 3000)
  private val all    = Features(panes = true, skew = true, lateness = true)
  private var spark: SparkSession = _

  override def beforeAll(): Unit = spark = JoinSystem.session(4, P)
  override def afterAll(): Unit  = spark.stop()

  private def dir() = Files.createTempDirectory("awj").toString

  private case class Tick(truth: Matches, baseline: BatchResult, adaptive: BatchResult)

  private def run(workloads: Seq[Workload], keys: Int = 200): Seq[Tick] = {
    val src    = new WorkloadSource(11, keys, start, 8000)
    val oracle = new Oracle(cfg.windowMs, 8000)
    val base   = new BaselineJoin(spark, cfg, dir())
    val adapt  = new AdaptiveJoin(spark, cfg, dir(), start, () => all)
    try workloads.map { w =>
      val events = src.tick(w, 1000)
      Tick(oracle.add(events), base.process(events), adapt.process(events))
    } finally { base.stop(); adapt.stop() }
  }

  private def sum(m: Seq[Matches]) = m.foldLeft(Matches.Empty)(_ + _)

  test("in-order input: every batch of both systems equals the true result while settings change") {
    // Uniform, then a hot key, a burst, and uniform again: forces splits, merges and new pane sizes.
    val load = Seq.fill(5)(Workload(400, 0, 0, 0)) ++ Seq.fill(8)(Workload(400, 1.5, 0, 0)) ++
      Seq.fill(4)(Workload(1600, 1.5, 0, 0)) ++ Seq.fill(10)(Workload(400, 0, 0, 0))
    val ticks = run(load)
    ticks.foreach { t =>
      assert(t.truth.count > 0)
      assert(t.baseline.matches == t.truth)
      assert(t.adaptive.matches == t.truth)
    }
    val settings = ticks.flatMap(_.adaptive.changes.map(_.setting)).toSet
    assert(settings == Set("lateness", "pane size", "hot keys"))
    assert(ticks.map(_.adaptive.plan.get.route.hot.size).max > 0)
  }

  test("disorder: the adaptive join raises its lateness and stays more complete than the baseline") {
    val ticks = run(Seq.fill(6)(Workload(400, 0, 0, 0)) ++ Seq.fill(24)(Workload(400, 0, 0.3, 3000)))
    def complete(f: Tick => Matches) = sum(ticks.map(f)).count.toDouble / sum(ticks.map(_.truth)).count
    assert(ticks.map(_.adaptive.latenessMs).min < 3000 && ticks.last.adaptive.latenessMs > 5000)
    assert(complete(_.adaptive.matches) > complete(_.baseline.matches))
    assert(complete(_.adaptive.matches) <= 1 && complete(_.baseline.matches) <= 1)
    // Also right after the change, before lateness has had time to rise.
    val onset = ticks.slice(6, 14)
    assert(sum(onset.map(_.adaptive.matches)).count >= 0.97 * sum(onset.map(_.truth)).count)
  }

  test("state of keys that go quiet is cleaned up") {
    val sys = new AdaptiveJoin(spark, cfg, dir(), start, () => all)
    try {
      val first = sys.process((0L until 100L).map(i => Event((i % 2).toInt, i, i, start + i)))
      assert(first.stateRows == 100)
      // Only key 1000 speaks from here on, moving both streams' clocks forward.
      val later = (1 to 12).map { t =>
        sys.process(Seq(Event(0, 1000L + 2 * t, 1000, start + t * 1000), Event(1, 1001L + 2 * t, 1000, start + t * 1000)))
      }
      assert(later.last.stateRows < 20)
    } finally sys.stop()
  }

  test("our partition formula matches where Spark really sends each group") {
    val s = spark; import s.implicits._
    s.conf.set("spark.sql.adaptive.enabled", false) // as in streaming queries; it would merge partitions
    val where = (for (k <- 0L until 50L; salt <- 0 until 4) yield GroupKey(k, salt)).toDS()
      .groupByKey(identity).mapGroups((g, _) => (g.key, g.salt, TaskContext.getPartitionId())).collect()
    assert(where.length == 200)
    where.foreach { case (k, salt, p) => assert(AdaptiveJoin.partitionOf(P)(k, salt) == p) }
  }
}
