package awj.core

/** Counts of tuple delays in geometric buckets, small enough to merge and keep for many batches. */
final case class DelayHistogram(counts: Map[Int, Long]) {
  def total: Long = counts.valuesIterator.sum
  def +(o: DelayHistogram): DelayHistogram =
    DelayHistogram(o.counts.foldLeft(counts) { case (m, (b, n)) => m.updated(b, m.getOrElse(b, 0L) + n) })

  /** Upper bound, in ms, of the bucket containing quantile `q`. */
  def quantile(q: Double): Long = {
    val target = math.ceil(total * q).toLong
    val sorted = counts.toVector.sortBy(_._1)
    val cum    = sorted.scanLeft(0L)(_ + _._2).tail
    sorted.zip(cum).collectFirst { case ((b, _), c) if c >= target => DelayHistogram.upper(b) }.getOrElse(0L)
  }
}

object DelayHistogram {
  val Empty: DelayHistogram = DelayHistogram(Map.empty)
  private val Base = math.log(1.1)
  def bucket(delayMs: Long): Int = if (delayMs <= 0) 0 else 1 + math.ceil(math.log(delayMs.toDouble) / Base - 1e-9).toInt
  def upper(bucket: Int): Long   = if (bucket == 0) 0 else math.ceil(math.exp((bucket - 1) * Base)).toLong
}

/** What the router saw in one batch. Delays include tuples that were dropped as too late. */
final case class RouterStats(
    rowsR: Long, rowsS: Long, dropped: Long, maxTsR: Long, maxTsS: Long,
    delays: DelayHistogram, sample: Map[Long, Long]) {
  def +(o: RouterStats): RouterStats = RouterStats(
    rowsR + o.rowsR, rowsS + o.rowsS, dropped + o.dropped,
    math.max(maxTsR, o.maxTsR), math.max(maxTsS, o.maxTsS), delays + o.delays,
    o.sample.foldLeft(sample) { case (m, (k, n)) => m.updated(k, m.getOrElse(k, 0L) + n) })
}

object RouterStats {
  val Empty: RouterStats = RouterStats(0, 0, 0, Long.MinValue, Long.MinValue, DelayHistogram.Empty, Map.empty)
}

/** Which parts of the join may adapt. Switching one off returns it to its fixed setting. */
final case class Features(panes: Boolean, skew: Boolean, lateness: Boolean)

final case class ControllerConfig(
    windowMs: Long,
    partitions: Int,
    fixedLatenessMs: Long,
    fixedPaneMs: Long = 1000,
    paneTuples: Int = 10000,
    minPaneMs: Long = 250,
    minLatenessMs: Long = 500,
    maxLatenessMs: Long = 30000,
    minRouteGapMs: Long = 3000)

final case class ControllerState(
    rate: Double, shares: Map[Long, Double], delays: Vector[DelayHistogram], lastRouteTs: Long)

object ControllerState {
  val Initial: ControllerState = ControllerState(0, Map.empty, Vector.empty, Long.MinValue / 2)
}

/** A setting that changed, and why. */
final case class Change(setting: String, text: String)

/** Turns one batch's measurements into the next batch's plan. Pure, so it is testable without Spark. */
final class Controller(cfg: ControllerConfig, partitionOf: (Long, Int) => Int) {

  def next(st: ControllerState, plan: Plan, b: RouterStats, f: Features): (ControllerState, Plan, Seq[Change]) = {
    val maxR = math.max(plan.maxTsR, b.maxTsR)
    val maxS = math.max(plan.maxTsS, b.maxTsS)
    val now  = math.max(maxR, maxS)

    val span    = math.max(1L, now - math.max(plan.maxTsR, plan.maxTsS))
    val seen    = (b.rowsR + b.rowsS) / 2.0 * 1000 / span
    val rate    = if (st.rate == 0) seen else 0.5 * st.rate + 0.5 * seen
    val delays  = (st.delays :+ b.delays).takeRight(10)
    val sampled = math.max(1L, b.sample.valuesIterator.sum).toDouble
    val shares  = (st.shares.keySet ++ b.sample.keySet).iterator.map { k =>
      k -> (0.6 * st.shares.getOrElse(k, 0.0) + 0.4 * b.sample.getOrElse(k, 0L) / sampled)
    }.filter(_._2 > 0.002).toMap

    val (lateness, why1) = nextLateness(plan.latenessMs, delays, f)
    val (pane, why2)     = nextPane(plan.paneMs, rate, f)
    val watermark        = math.max(plan.watermark, math.min(maxR, maxS) - lateness)

    val current = plan.route.copy(maxTs = math.max(plan.route.maxTs, now))
    val live    = plan.routes.init.filter(_.maxTs + cfg.windowMs >= watermark) :+ current
    val hot     = nextHot(current.hot, shares, f)
    val changed = hot.map(h => h.key -> h.salts) != current.hot.map(h => h.key -> h.salts)
    val (routes, lastRoute, why3) =
      if (changed && now - st.lastRouteTs >= cfg.minRouteGapMs)
        (live :+ RouteVersion(current.ver + 1, hot, now), now, Seq(Change("hot keys", describe(current.hot, hot))))
      else (live, st.lastRouteTs, Nil)

    ( ControllerState(rate, shares, delays, lastRoute),
      Plan(plan.batchId + 1, plan.windowMs, watermark, lateness, pane, maxR, maxS, routes),
      why1 ++ why2 ++ why3 )
  }

  // Rises at once when tuples arrive later than expected; falls by at most 20% per batch.
  private def nextLateness(current: Long, delays: Vector[DelayHistogram], f: Features): (Long, Seq[Change]) = {
    val p      = delays.reduce(_ + _).quantile(0.995)
    val target = math.max(cfg.minLatenessMs, math.min(cfg.maxLatenessMs, (1.2 * p).toLong))
    val next =
      if (!f.lateness) cfg.fixedLatenessMs
      else if (target > current) target
      else if (target < 0.9 * current) math.max(target, (0.8 * current).toLong)
      else current
    val why = if (f.lateness) s"99.5% of tuples are at most ${sec(p)} late" else "lateness tuning is off"
    (next, if (next == current) Nil else Seq(Change("lateness", s"${sec(current)} → ${sec(next)}: $why")))
  }

  private def nextPane(current: Long, rate: Double, f: Features): (Long, Seq[Change]) = {
    val raw = cfg.paneTuples * 1000.0 / math.max(rate, 1)
    val next =
      if (!f.panes) cfg.fixedPaneMs
      else if (raw >= 0.85 * current && raw < 1.9 * current) current
      else Iterator.iterate(cfg.minPaneMs)(_ * 2).takeWhile(_ <= cfg.windowMs / 2)
        .takeWhile(p => p == cfg.minPaneMs || p <= 1.05 * raw).toSeq.last
    val why = if (f.panes) f"$rate%,.0f tuples/s per stream" else "adaptive panes are off"
    (next, if (next == current) Nil else Seq(Change("pane size", s"${sec(current)} → ${sec(next)}: $why")))
  }

  // A key is split so that each part is at most a quarter of an average partition's share.
  private def nextHot(current: Seq[HotKey], shares: Map[Long, Double], f: Features): Seq[HotKey] =
    if (!f.skew) Nil
    else {
      val part = 0.25 / cfg.partitions
      def want(share: Double) =
        Iterator.iterate(1)(_ * 2).find(n => share / n <= part || n >= cfg.partitions).get
      val old = current.map(h => h.key -> h.salts.length).toMap
      (shares.keySet ++ old.keySet).toSeq.flatMap { k =>
        val share = shares.getOrElse(k, 0.0)
        val have  = old.getOrElse(k, 1)
        // Grow when needed; shrink only when the share is clearly lower, so splits do not flap.
        val n = if (want(share) > have) want(share) else if (want(share * 1.6) < have) want(share * 1.6) else have
        if (n > 1) Some(HotKey(k, share, SaltPlacement.salts(k, n, cfg.partitions, partitionOf))) else None
      }.sortBy(h => (-h.salts.length, h.key))
    }

  private def describe(old: Seq[HotKey], hot: Seq[HotKey]): String = {
    val before = old.map(h => h.key -> h.salts.length).toMap
    val split = hot.filter(h => h.salts.length != before.getOrElse(h.key, 1)).sortBy(-_.share)
      .map(h => f"key ${h.key} (${h.share * 100}%.0f%% of R) over ${h.salts.length} partitions")
    val merged = old.filterNot(h => hot.exists(_.key == h.key)).map(h => s"key ${h.key} back to one")
    (split ++ merged).mkString("; ")
  }

  private def sec(ms: Long): String = if (ms < 1000) s"$ms ms" else f"${ms / 1000.0}%.1f s"
}
