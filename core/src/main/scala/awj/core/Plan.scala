package awj.core

/** A key spread over several sub-keys. Salt lists for a key are always prefixes of one another. */
final case class HotKey(key: Long, share: Double, salts: Seq[Int])

/** One generation of hot-key routing. `maxTs` is the newest event time stored under it. */
final case class RouteVersion(ver: Int, hot: Seq[HotKey], maxTs: Long)

/**
  * All settings used by one micro-batch. The last entry of `routes` is the current version.
  *
  * The watermark decides what is still held: a tuple stays in memory, and can be matched, while
  * `ts + windowMs >= watermark`. Lateness is how far the watermark trails the newest tuples.
  */
final case class Plan(
    batchId: Long, windowMs: Long, watermark: Long, latenessMs: Long, paneMs: Long,
    maxTsR: Long, maxTsS: Long, routes: Seq[RouteVersion]) {
  def route: RouteVersion = routes.last
  def holds(ts: Long): Boolean = ts + windowMs >= watermark
}

object Plan {
  def initial(startTs: Long, windowMs: Long, latenessMs: Long, paneMs: Long): Plan =
    Plan(0, windowMs, startTs - 60000, latenessMs, paneMs, startTs, startTs, Seq(RouteVersion(0, Nil, startTs)))
}

/** Picks salts for a key that land on different partitions, starting with salt 0. */
object SaltPlacement {
  def salts(key: Long, n: Int, partitions: Int, partitionOf: (Long, Int) => Int): Seq[Int] = {
    val used  = scala.collection.mutable.Set.empty[Int]
    Iterator.from(0).filter(s => used.add(partitionOf(key, s))).take(math.min(n, partitions)).toVector
  }
}

/**
  * Sends tuples to groups so that every matching pair meets exactly once, even while the split of a
  * hot key is changing and tuples stored under older splits are still live:
  *
  *  - R goes to one salt of the current version and is stored there. For each older live version it
  *    also visits the salt it would have had then, only to meet S tuples stored at that time.
  *  - S goes to every salt used by any live version, because older R tuples may be on any of them,
  *    but is stored only on the current version's salts.
  */
final class Router(plan: Plan) {
  private val one     = Array(0)
  private val current = plan.route.ver
  private val clock   = new java.sql.Timestamp(plan.watermark)
  // key -> salts per live version, oldest first. Keys that are normal in every version are absent.
  private val hot: Map[Long, Array[(Int, Array[Int])]] =
    plan.routes.flatMap(_.hot.map(_.key)).distinct.map { key =>
      key -> plan.routes.map { v =>
        v.ver -> v.hot.find(_.key == key).map(_.salts.toArray).getOrElse(one)
      }.toArray
    }.toMap

  /**
    * Whether a tuple is too late to match anything still held. Spark's join already rejects tuples
    * behind the watermark, but partners up to one window older are kept, so most of those tuples
    * still have matches waiting.
    */
  def isTooLate(e: Event): Boolean = !plan.holds(e.ts)

  def route(e: Event): Seq[Routed] = hot.get(e.key) match {
    case None => Seq(row(e, 0, Router.AnyVersion, store = true))
    case Some(versions) if e.stream == Streams.R =>
      val h        = Hash.mix(e.id) >>> 1
      def pick(salts: Array[Int]) = salts((h % salts.length).toInt)
      if (versions.forall(_._2.length == versions.head._2.length))
        Seq(row(e, pick(versions.head._2), Router.AnyVersion, store = true))
      else
        versions.toSeq.map { case (ver, salts) => row(e, pick(salts), ver, store = ver == current) }
    case Some(versions) =>
      val keep = versions.last._2.length
      versions.maxBy(_._2.length)._2.toSeq.zipWithIndex.map { case (salt, i) =>
        row(e, salt, Router.AnyVersion, store = i < keep)
      }
  }

  private def row(e: Event, salt: Int, probeVer: Int, store: Boolean) =
    Routed(e.key, salt, e.stream, e.id, e.ts, current, probeVer, store, clock)
}

object Router { val AnyVersion: Int = -1 }
