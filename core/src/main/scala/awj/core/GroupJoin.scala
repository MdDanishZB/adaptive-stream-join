package awj.core

import scala.collection.mutable

/**
  * A block of stored tuples from one stream, covering event times [start, start + len).
  * `vers` holds the routing version each S tuple was stored under; it is empty for R.
  */
final case class Pane(
    start: Long, len: Long, minTs: Long, maxTs: Long,
    ids: Array[Long], ts: Array[Long], vers: Array[Int])

/** Everything stored for one (key, salt) group. */
final case class JoinState(r: Seq[Pane], s: Seq[Pane]) {
  def size: Int = r.iterator.map(_.ids.length).sum + s.iterator.map(_.ids.length).sum
}

object JoinState { val Empty: JoinState = JoinState(Nil, Nil) }

/**
  * A tuple on its way to one (key, salt) group.
  *
  * @param probeVer which S tuples an R tuple compares with: those stored under this routing version
  *                 ([[Router.AnyVersion]] for all). Unused for S.
  * @param store    whether this copy is kept, or only compared and discarded
  * @param clock    the batch's logical watermark; drives Spark's timers
  */
final case class Routed(
    key: Long, salt: Int, stream: Int, id: Long, ts: Long,
    ver: Int, probeVer: Int, store: Boolean, clock: java.sql.Timestamp)

final case class Joined(rId: Long, sId: Long)

/**
  * The join inside one group: evict, then R against old S, then S against all R.
  *
  * Panes are evicted whole, so one may still contain tuples that are no longer held according to the
  * plan. Those are skipped, which keeps the result independent of pane sizes and of when Spark happens
  * to clean a group up.
  */
object GroupJoin {

  private final class Block(val start: Long, val len: Long, var minTs: Long, var maxTs: Long,
      var ids: Array[Long], var ts: Array[Long], var vers: Array[Int], var n: Int) {

    def add(id: Long, t: Long, ver: Int, versioned: Boolean): Unit = {
      if (n == ids.length) {
        val cap = math.max(4, n * 2)
        ids = java.util.Arrays.copyOf(ids, cap)
        ts = java.util.Arrays.copyOf(ts, cap)
        if (versioned) vers = java.util.Arrays.copyOf(vers, cap)
      }
      ids(n) = id; ts(n) = t
      if (versioned) vers(n) = ver
      n += 1
      minTs = math.min(minTs, t); maxTs = math.max(maxTs, t)
    }

    def toPane: Pane =
      if (n == ids.length) Pane(start, len, minTs, maxTs, ids, ts, vers)
      else Pane(start, len, minTs, maxTs, ids.take(n), ts.take(n), vers.take(n))
  }

  private final class Side(panes: Seq[Pane], versioned: Boolean, paneMs: Long) {
    val blocks: mutable.ArrayBuffer[Block] =
      panes.iterator.map(p => new Block(p.start, p.len, p.minTs, p.maxTs, p.ids, p.ts, p.vers, p.ids.length))
        .to(mutable.ArrayBuffer)

    // A changed pane size only affects panes created from now on. Panes may then overlap, which is
    // harmless: lookups always check exact timestamps.
    def add(id: Long, t: Long, ver: Int): Unit = {
      val block = blocks.find(b => b.start <= t && t < b.start + b.len).getOrElse {
        val b = new Block(Math.floorDiv(t, paneMs) * paneMs, paneMs, Long.MaxValue, Long.MinValue,
          Array.emptyLongArray, Array.emptyLongArray, Array.emptyIntArray, 0)
        blocks += b
        b
      }
      block.add(id, t, ver, versioned)
    }

    def probe(t: Long, plan: Plan)(hit: (Long, Int) => Unit): Unit = {
      val oldest = math.max(t - plan.windowMs, plan.watermark - plan.windowMs)
      val newest = t + plan.windowMs
      var b = 0
      while (b < blocks.length) {
        val block = blocks(b)
        if (block.maxTs >= oldest && block.minTs <= newest) {
          var i = 0
          while (i < block.n) {
            if (block.ts(i) >= oldest && block.ts(i) <= newest) hit(block.ids(i), if (versioned) block.vers(i) else 0)
            i += 1
          }
        }
        b += 1
      }
    }
  }

  def step(state: JoinState, rows: Iterator[Routed], plan: Plan)(
      emit: (Long, Long) => Unit): JoinState = {
    val r = new Side(state.r.filter(p => plan.holds(p.maxTs)), versioned = false, plan.paneMs)
    val s = new Side(state.s.filter(p => plan.holds(p.maxTs)), versioned = true, plan.paneMs)
    val (rs, ss) = rows.toVector.partition(_.stream == Streams.R)

    rs.foreach { x =>
      s.probe(x.ts, plan) { (id, ver) =>
        if (x.probeVer == Router.AnyVersion || x.probeVer == ver) emit(x.id, id)
      }
    }
    rs.foreach(x => if (x.store) r.add(x.id, x.ts, 0))
    ss.foreach { x =>
      r.probe(x.ts, plan)((id, _) => emit(id, x.id))
      if (x.store) s.add(x.id, x.ts, x.ver)
    }
    JoinState(r.blocks.iterator.map(_.toPane).toVector, s.blocks.iterator.map(_.toPane).toVector)
  }
}
