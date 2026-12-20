package awj.core

/** One input tuple. `ts` is event time in epoch milliseconds; `id` is unique across both streams. */
final case class Event(stream: Int, id: Long, key: Long, ts: Long)

object Streams {
  val R = 0
  val S = 1
}

object Hash {

  /** 64-bit finaliser from SplitMix64. */
  def mix(x: Long): Long = {
    var z = x + 0x9e3779b97f4a7c15L
    z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L
    z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL
    z ^ (z >>> 31)
  }

  /** Hash of one joined pair. Sums of these identify a multiset of pairs regardless of order. */
  def pair(rId: Long, sId: Long): Long = mix(mix(rId) + 31 * sId)
}

/** A set of joined pairs, reduced to its size and an order-independent fingerprint. */
final case class Matches(count: Long, fingerprint: Long) {
  def +(o: Matches): Matches = Matches(count + o.count, fingerprint + o.fingerprint)
}

object Matches { val Empty: Matches = Matches(0, 0) }
