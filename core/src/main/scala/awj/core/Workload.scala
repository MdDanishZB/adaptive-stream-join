package awj.core

import java.util.SplittableRandom
import scala.collection.mutable

/**
  * What the input currently looks like.
  *
  * @param rate         tuples per second, per stream
  * @param zipf         skew of R's keys (0 = uniform). S favours the same keys far more mildly: if both
  *                     were strongly skewed, the output would grow with the square of the hot key's share.
  * @param lateFraction share of tuples that arrive late
  * @param meanDelayMs  mean delay of those late tuples (exponential, capped)
  */
final case class Workload(rate: Int, zipf: Double, lateFraction: Double, meanDelayMs: Int) {
  def zipfS: Double = zipf / 5
}

/** Draws ranks 0 until n with probability proportional to 1 / (rank + 1)^z. */
final class Zipf(n: Int, z: Double) {
  private val cumulative: Array[Double] = {
    val c = new Array[Double](n)
    var sum = 0.0
    var i = 0
    while (i < n) { sum += math.pow(i + 1.0, -z); c(i) = sum; i += 1 }
    c.map(_ / sum)
  }

  def sample(u: Double): Int = {
    val i = java.util.Arrays.binarySearch(cumulative, u)
    math.min(if (i >= 0) i + 1 else -i - 1, n - 1)
  }

  def share(rank: Int): Double = cumulative(rank) - (if (rank == 0) 0.0 else cumulative(rank - 1))
}

private final case class Arrival(at: Long, e: Event)

/** Generates both streams tick by tick, in arrival order. The same seed gives the same events. */
final class WorkloadSource(seed: Long, keys: Int, startTs: Long, maxDelayMs: Int) {
  private val keyRng   = new SplittableRandom(seed)
  private val delayRng = new SplittableRandom(seed ^ 0x5bd1e995L)
  private val samplers = mutable.Map.empty[Double, Zipf]

  // Rank -> key, so that the hottest key is not always key 0.
  private val keyOfRank: Array[Long] = {
    val a   = Array.tabulate(keys)(_.toLong)
    val rng = new SplittableRandom(seed + 1)
    for (i <- a.indices.reverse.dropRight(1)) {
      val j = rng.nextInt(i + 1); val t = a(i); a(i) = a(j); a(j) = t
    }
    a
  }

  private var pending = Vector.empty[Arrival]
  private var now     = startTs
  private var nextId  = 0L

  def eventTime: Long = now

  /** Advances event time by `durationMs` and returns everything that arrives in that span. */
  def tick(w: Workload, durationMs: Int): Vector[Event] = {
    val end   = now + durationMs
    val n     = math.round(w.rate * durationMs / 1000.0).toInt
    val zipfR = sampler(w.zipf)
    val zipfS = sampler(w.zipfS)
    val fresh = Vector.newBuilder[Arrival]
    for (i <- 0 until n; stream <- 0 to 1) {
      val ts   = now + i.toLong * durationMs / n
      val rank = if (stream == Streams.R) zipfR.sample(keyRng.nextDouble()) else zipfS.sample(keyRng.nextDouble())
      fresh += Arrival(ts + delay(w), Event(stream, nextId, keyOfRank(rank), ts))
      nextId += 1
    }
    val (arrived, later) = (pending ++ fresh.result()).partition(_.at < end)
    pending = later
    now = end
    arrived.sortBy(a => (a.at, a.e.ts, a.e.id)).map(_.e)
  }

  private def sampler(z: Double) = samplers.getOrElseUpdate(z, new Zipf(keys, z))

  // Always draws twice, so changing the disorder never changes which keys are generated.
  private def delay(w: Workload): Long = {
    val late = delayRng.nextDouble() < w.lateFraction
    val d    = -w.meanDelayMs * math.log(1 - delayRng.nextDouble())
    if (late) math.max(1L, math.min(d, maxDelayMs.toDouble).toLong) else 0L
  }
}

/**
  * The true join result: every pair within the window, however late either side arrived.
  * Pairs are counted when their second tuple arrives.
  */
final class Oracle(windowMs: Long, maxDelayMs: Long) {
  private final class Side { val ts = mutable.ArrayBuffer.empty[Long]; val ids = mutable.ArrayBuffer.empty[Long] }
  private val state = mutable.HashMap.empty[(Long, Int), Side]
  private var maxTs = Long.MinValue

  def add(events: Iterable[Event]): Matches = {
    var count = 0L
    var sum   = 0L
    for (e <- events) {
      state.get((e.key, 1 - e.stream)).foreach { other =>
        var i = 0
        while (i < other.ts.length) {
          if (math.abs(other.ts(i) - e.ts) <= windowMs) {
            count += 1
            sum += (if (e.stream == Streams.R) Hash.pair(e.id, other.ids(i)) else Hash.pair(other.ids(i), e.id))
          }
          i += 1
        }
      }
      val mine = state.getOrElseUpdate((e.key, e.stream), new Side)
      mine.ts += e.ts
      mine.ids += e.id
      maxTs = math.max(maxTs, e.ts)
    }
    prune()
    Matches(count, sum)
  }

  private def prune(): Unit = {
    val horizon = maxTs - windowMs - maxDelayMs - 1000
    state.filterInPlace { (_, side) =>
      if (side.ts.exists(_ < horizon)) {
        val keep = side.ts.indices.filter(side.ts(_) >= horizon)
        val (ts, ids) = (keep.map(side.ts(_)), keep.map(side.ids(_)))
        side.ts.clear(); side.ids.clear()
        side.ts ++= ts; side.ids ++= ids
      }
      side.ts.nonEmpty
    }
  }
}
