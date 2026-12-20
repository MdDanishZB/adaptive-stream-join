package awj.core

import org.scalatest.funsuite.AnyFunSuite

class ControllerSpec extends AnyFunSuite {
  private val cfg  = ControllerConfig(windowMs = 10000, partitions = 8, fixedLatenessMs = 10000)
  private val ctl  = new Controller(cfg, (k, s) => ((Hash.mix(k * 31 + s) >>> 1) % 8).toInt)
  private val on   = Features(panes = true, skew = true, lateness = true)
  private val t0   = 1000000L

  private def stats(tick: Int, rate: Long = 5000, delayMs: Long = 0, lateShare: Double = 0, hot: Double = 0) = {
    val late = (rate * 2 * lateShare).toLong
    RouterStats(rate, rate, 0, t0 + tick * 1000, t0 + tick * 1000,
      DelayHistogram(Map(0 -> (rate * 2 - late), DelayHistogram.bucket(delayMs) -> late).filter(_._2 > 0)),
      Map(42L -> (hot * 500).toLong) ++ (1000L until 1000L + (500 * (1 - hot)).toLong).map(_ -> 1L))
  }

  private def run(n: Int, from: (ControllerState, Plan) = (ControllerState.Initial, Plan.initial(t0, 10000, 10000, 1000)),
      start: Int = 1, f: Features = on)(s: Int => RouterStats): Vector[(ControllerState, Plan, Seq[Change])] =
    (start until start + n).scanLeft((from._1, from._2, Seq.empty[Change])) { case ((st, p, _), i) => ctl.next(st, p, s(i), f) }.tail.toVector

  test("lateness falls gradually on in-order data and jumps up when tuples arrive late") {
    val calm = run(20)(stats(_))
    assert(calm.head._2.latenessMs == 8000 && calm.last._2.latenessMs < 600) // within 10% of the 500 ms floor
    val late = run(1, (calm.last._1, calm.last._2), 21)(stats(_, delayMs = 6000, lateShare = 0.2))
    assert(late.last._2.latenessMs >= 7200 && late.last._2.latenessMs < 8500)
  }

  test("the watermark never goes back, even when lateness rises") {
    val plans = run(40)(i => stats(i, delayMs = 6000, lateShare = if (i > 20) 0.3 else 0)).map(_._2.watermark)
    assert(plans == plans.sorted)
  }

  test("pane size follows the rate and settles") {
    val normal = run(5)(stats(_))
    assert(normal.last._2.paneMs == 2000)
    val burst = run(8, (normal.last._1, normal.last._2), 6)(stats(_, rate = 20000))
    assert(burst.last._2.paneMs == 500 && burst.takeRight(4).forall(_._3.forall(_.setting != "pane size")))
  }

  test("a hot key is split, stays stable, and is merged back when it cools") {
    val hot = run(12)(stats(_, hot = 0.4))
    assert(hot.last._2.route.hot.map(h => (h.key, h.salts.length)) == Seq((42L, 8)))
    assert(hot.takeRight(6).forall(_._2.route.ver == hot.last._2.route.ver))
    val cool = run(30, (hot.last._1, hot.last._2), 13)(stats(_))
    assert(cool.last._2.route.hot.isEmpty)
    assert(cool.last._2.routes.size == 1) // older versions have been retired
  }

  test("features that are off use their fixed settings") {
    val p = run(10, f = Features(panes = false, skew = false, lateness = false))(stats(_, hot = 0.4)).last._2
    assert(p.latenessMs == 10000 && p.paneMs == 1000 && p.route.hot.isEmpty)
  }
}
