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

/** The join inside one group: evict, then R against old S, then S against all R. */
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

    def probe(t: Long, windowMs: Long)(hit: (Long, Int) => Unit): Unit = {
      var b = 0
      while (b < blocks.length) {
        val block = blocks(b)
        if (block.maxTs >= t - windowMs && block.minTs <= t + windowMs) {
          var i = 0
          while (i < block.n) {
            if (math.abs(block.ts(i) - t) <= windowMs) hit(block.ids(i), if (versioned) block.vers(i) else 0)
            i += 1
          }
        }
        b += 1
      }
    }
  }

  def expired(p: Pane, watermark: Long, windowMs: Long): Boolean = p.maxTs + windowMs < watermark

  def step(state: JoinState, rows: Iterator[Routed], watermark: Long, windowMs: Long, paneMs: Long)(
      emit: (Long, Long) => Unit): JoinState = {
    val r = new Side(state.r.filterNot(expired(_, watermark, windowMs)), versioned = false, paneMs)
    val s = new Side(state.s.filterNot(expired(_, watermark, windowMs)), versioned = true, paneMs)
    val (rs, ss) = rows.toVector.partition(_.stream == Streams.R)

    rs.foreach { x =>
      s.probe(x.ts, windowMs) { (id, ver) =>
        if (x.probeVer == Router.AnyVersion || x.probeVer == ver) emit(x.id, id)
      }
    }
    rs.foreach(x => if (x.store) r.add(x.id, x.ts, 0))
    ss.foreach { x =>
      r.probe(x.ts, windowMs)((id, _) => emit(id, x.id))
      if (x.store) s.add(x.id, x.ts, x.ver)
    }
    JoinState(r.blocks.iterator.map(_.toPane).toVector, s.blocks.iterator.map(_.toPane).toVector)
  }
}
