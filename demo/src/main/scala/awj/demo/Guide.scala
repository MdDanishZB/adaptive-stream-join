package awj.demo

import awj.core.{Features, Workload}

final case class Step(title: String, caption: String, workload: Workload, features: Features, seconds: Int)

/** The scripted walk-through. Captions say what to look at; the numbers on screen are live. */
object Guide {
  private val on = Features(panes = true, skew = true, lateness = true)

  val Steps: Seq[Step] = Seq(
    Step("Steady load",
      "Both joins return exactly the same matches. Nothing arrives late, so the adaptive join lowers its lateness and keeps less data in memory.",
      Workload(5000, 0, 0, 0), on, 28),
    Step("Hot key",
      "One key now carries over a third of stream R. It overloads one baseline partition, while the adaptive join spreads it over several.",
      Workload(5000, 1.5, 0, 0), on, 20),
    Step("Burst",
      "Input rises to four times the rate while the key is still hot. A join above the dashed line needs longer to process data than the data took to arrive, so it is falling behind.",
      Workload(20000, 1.5, 0, 0), on, 20),
    Step("Splitting switched off",
      "Same burst, but our hot-key splitting is off, and our busiest partition is overloaded again. We still lead the baseline, because most of our speed comes from how our operator stores its data.",
      Workload(20000, 1.5, 0, 0), on.copy(skew = false), 20),
    Step("Late data",
      "Back to normal load, but 30% of tuples arrive late. The baseline rejects every tuple beyond its fixed limit. The adaptive join still matches them with what it holds, and starts waiting longer, which means holding more data.",
      Workload(5000, 0, 0.3, 5000), on, 50)
  )
}
