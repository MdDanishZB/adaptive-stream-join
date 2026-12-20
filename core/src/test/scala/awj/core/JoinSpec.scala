package awj.core

import org.scalacheck.Gen
import org.scalatest.funsuite.AnyFunSuite
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

/** Runs routing and group join together, as Spark would, and compares with a brute-force join. */
class JoinSpec extends AnyFunSuite with ScalaCheckPropertyChecks {
  private val P = 8
  private def partitionOf(k: Long, s: Int) = (Hash.mix(k * 31 + s) >>> 1).toInt % P match { case x if x < 0 => x + P; case x => x }

  private def brute(events: Seq[Event], window: Long) = {
    val (r, s) = events.partition(_.stream == Streams.R)
    (for (a <- r; b <- s if a.key == b.key && math.abs(a.ts - b.ts) <= window) yield (a.id, b.id)).sorted
  }

  /** What the join produced, plus the watermark of the batch each tuple arrived in. */
  private case class Run(pairs: Seq[(Long, Long)], versions: Int, watermarkOf: Map[Long, (Int, Long)])

  /** Every batch gets a random pane size and, often, a new random split of every key. */
  private def simulate(events: Seq[Event], window: Long, seed: Long): Run = {
    val rng   = new scala.util.Random(seed)
    var plan  = Plan.initial(events.head.ts, window, 500, 1000)
    var state = Map.empty[(Long, Int), JoinState]
    val out   = Seq.newBuilder[(Long, Long)]
    var rest  = events
    var versions = 1
    val seen  = Map.newBuilder[Long, (Int, Long)]
    while (rest.nonEmpty) {
      val (batch, tail) = rest.splitAt(1 + rng.nextInt(40))
      rest = tail
      val router = new Router(plan)
      batch.foreach(e => seen += e.id -> (plan.batchId.toInt -> plan.watermark))
      val rows   = batch.filterNot(router.isTooLate).flatMap(router.route)
      rows.groupBy(x => (x.key, x.salt)).foreach { case (g, xs) =>
        val next = GroupJoin.step(state.getOrElse(g, JoinState.Empty), xs.iterator, plan) {
          (r, s) => out += ((r, s))
        }
        state = if (next.size == 0) state - g else state.updated(g, next)
      }
      def max(s: Int, old: Long) = (batch.filter(_.stream == s).map(_.ts) :+ old).max
      val (mr, ms) = (max(0, plan.maxTsR), max(1, plan.maxTsS))
      val now      = math.max(mr, ms)
      val wm       = math.max(plan.watermark, math.min(mr, ms) - plan.latenessMs)
      val cur      = plan.route.copy(maxTs = now)
      val live     = plan.routes.init.filter(_.maxTs + window >= wm) :+ cur
      val routes = if (rng.nextInt(3) > 0) live else {
        versions += 1
        live :+ RouteVersion(cur.ver + 1, (0L until 3L).map { k =>
          HotKey(k, 0, SaltPlacement.salts(k, 1 << rng.nextInt(4), P, partitionOf))
        }, now)
      }
      plan = Plan(plan.batchId + 1, window, wm, plan.latenessMs, 250L << rng.nextInt(5), mr, ms, routes)
    }
    Run(out.result().sorted, versions, seen.result())
  }

  test("in-order input: exactly the brute-force result, however panes and splits change") {
    forAll(Gen.choose(0L, Long.MaxValue), Gen.oneOf(500L, 2000L, 8000L), minSuccessful(500)) { (seed, window) =>
      val rng = new scala.util.Random(seed)
      var ts  = 1000000L
      val events = Vector.tabulate(400) { i =>
        ts += rng.nextInt(60)
        Event(rng.nextInt(2), i.toLong, rng.nextInt(3).toLong, ts)
      }
      val run = simulate(events, window, seed)
      assert(run.versions > 1)
      assert(run.pairs == brute(events, window))
    }
  }

  test("a pair exactly one window apart joins; one millisecond more does not") {
    def join(gap: Long) = simulate(Seq(Event(0, 1, 0, 5000), Event(1, 2, 0, 5000 + gap)), 2000, 1).pairs
    assert(join(2000) == Seq((1L, 2L)))
    assert(join(2001).isEmpty)
  }

  // The exact rule: a pair is found if and only if the first tuple to arrive was accepted and is still
  // held when the second arrives. Pane sizes, splits and clean-up timing must make no difference.
  test("late input: finds every pair whose partner is still held, once, and nothing else") {
    var tooLate = 0
    var rescued = 0
    forAll(Gen.choose(0L, Long.MaxValue), Gen.oneOf(500L, 2000L, 8000L), minSuccessful(500)) { (seed, window) =>
      val rng = new scala.util.Random(seed)
      val events = Vector.tabulate(400) { i =>
        val ts    = 1000000L + i * 30
        val delay = if (rng.nextInt(3) == 0) rng.nextInt(12000) else 0
        (ts + delay, Event(rng.nextInt(2), i.toLong, rng.nextInt(3).toLong, ts))
      }.sortBy(_._1).map(_._2)
      val run  = simulate(events, window, seed)
      val byId = events.map(e => e.id -> e).toMap
      def held(e: Event, watermark: Long) = e.ts + window >= watermark
      val want = brute(events, window).filter { case (r, s) =>
        val (a, b) = if (run.watermarkOf(r)._1 <= run.watermarkOf(s)._1) (byId(r), byId(s)) else (byId(s), byId(r))
        val (atA, atB) = (run.watermarkOf(a.id)._2, run.watermarkOf(b.id)._2)
        if (b.ts < atB) rescued += 1
        held(a, atA) && held(b, atB) && held(a, atB)
      }
      tooLate += brute(events, window).size - want.size
      assert(run.pairs == want)
    }
    assert(tooLate > 0 && rescued > 0) // both situations were really exercised
  }

  test("a tuple is held until nothing can still join it") {
    val plan = Plan.initial(0, 2000, 500, 1000).copy(watermark = 2900)
    assert(plan.holds(900) && !plan.holds(899))
  }

  test("the oracle agrees with brute force, including late tuples") {
    val src    = new WorkloadSource(3, 20, 1000000L, 5000)
    val ticks  = Vector.fill(15)(src.tick(Workload(60, 1, 0.3, 1500), 1000))
    val oracle = new Oracle(2000, 5000)
    val got    = ticks.map(oracle.add).foldLeft(Matches.Empty)(_ + _)
    val want   = brute(ticks.flatten, 2000)
    assert(got == Matches(want.size.toLong, want.map { case (r, s) => Hash.pair(r, s) }.sum))
  }

  test("salts land on different partitions and shorter lists are prefixes of longer ones") {
    for (k <- 0L until 200L) {
      val all = SaltPlacement.salts(k, 8, P, partitionOf)
      assert(all.head == 0 && all.map(partitionOf(k, _)).toSet.size == 8)
      assert(SaltPlacement.salts(k, 2, P, partitionOf) == all.take(2))
    }
  }
}
