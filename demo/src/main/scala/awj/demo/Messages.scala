package awj.demo

import awj.core.{Features, Workload}

/** What one system did in one tick. Both systems get exactly the same input. */
final case class SystemView(
    ms: Long,               // Spark's own duration for the micro-batch
    matches: Long,
    exact: Boolean,         // same pairs as the true result, checked by fingerprint
    stateRows: Long,        // tuples held in the state store
    dropped: Long,          // tuples rejected as too late to match anything
    latenessMs: Long,
    work: Seq[Long],        // per partition: tuples received + matches produced
    partitionMs: Seq[Double])

final case class HotKeyView(key: Long, share: Double, partitions: Seq[Int])

final case class AdaptiveView(paneMs: Long, hot: Seq[HotKeyView], liveVersions: Int, changes: Seq[ChangeView])
final case class ChangeView(setting: String, text: String)

final case class TickView(
    tick: Int, workload: Workload, features: Features, step: Option[String],
    inputRows: Int, truth: Long, baseline: SystemView, adaptive: SystemView, settings: AdaptiveView)

final case class GuideView(step: Int, steps: Int, title: String, caption: String, ticksLeft: Int, ticks: Int)

/** Phases: starting, warming, running, paused, error. */
final case class StatusView(
    mode: String, phase: String, message: String, workload: Workload, features: Features,
    baselineLatenessMs: Long, windowMs: Long, partitions: Int, keys: Int, tickSeconds: Int, runsOn: String,
    guide: Option[GuideView], links: Seq[Link])

final case class Link(label: String, url: String)
