package awj.core

import org.scalatest.funsuite.AnyFunSuite

class WorkloadSpec extends AnyFunSuite {
  private def run(w: Workload, ticks: Int = 20) = {
    val src = new WorkloadSource(7, 1000, 1000000L, 20000)
    Vector.fill(ticks)(src.tick(w, 1000)).flatten
  }

  test("rate and skew match the settings") {
    val events = run(Workload(5000, 1.2, 0, 0))
    val r      = events.filter(_.stream == Streams.R)
    assert(r.size == 100000 && events.size == 200000)
    val top = r.groupBy(_.key).values.map(_.size).max / r.size.toDouble
    assert(math.abs(top - new Zipf(1000, 1.2).share(0)) < 0.01)
  }

  test("without disorder, event time never goes backwards") {
    val ts = run(Workload(5000, 1, 0, 2000)).map(_.ts)
    assert(ts == ts.sorted)
  }

  test("disorder delays about the requested share of tuples and changes nothing else") {
    val calm = run(Workload(1000, 1, 0, 0), 60)
    val late = run(Workload(1000, 1, 0.2, 1000), 60)
    var max  = 0L
    val behind = late.count { e => max = math.max(max, e.ts); e.ts < max }
    assert(math.abs(behind / late.size.toDouble - 0.2) < 0.02)
    assert(late.toSet.subsetOf(calm.toSet)) // the rest is still in flight at the end
  }
}
