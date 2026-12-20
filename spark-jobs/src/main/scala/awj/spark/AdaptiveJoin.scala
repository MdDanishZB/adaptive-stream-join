package awj.spark

import java.util.concurrent.atomic.AtomicReference

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import awj.core._
import org.apache.spark.sql.{Dataset, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Literal, Murmur3Hash, Pmod}
import org.apache.spark.sql.execution.streaming.MemoryStream
import org.apache.spark.sql.streaming.{GroupState, GroupStateTimeout, OutputMode, StreamingQuery}
import org.apache.spark.util.{CollectionAccumulator, LongAccumulator}

final case class GroupKey(key: Long, salt: Int)

/**
  * The proposed join: adaptive panes, hot-key splitting and tuned lateness, built on
  * flatMapGroupsWithState. After each batch, the controller turns that batch's measurements into the
  * plan for the next one.
  */
final class AdaptiveJoin(spark: SparkSession, cfg: JoinConfig, dir: String, startTs: Long, features: () => Features)
    extends JoinSystem {
  import spark.implicits._
  private implicit val sql: org.apache.spark.sql.SQLContext = spark.sqlContext

  private val plans      = s"$dir/plans"
  private val controller = new Controller(
    ControllerConfig(cfg.windowMs, cfg.partitions, cfg.fixedLatenessMs),
    AdaptiveJoin.partitionOf(cfg.partitions))
  private var memory  = ControllerState.Initial
  private val routed  = spark.sparkContext.collectionAccumulator[RouterStats]("router stats")
  private val stored  = spark.sparkContext.longAccumulator("stored tuples")
  private val input   = MemoryStream[Event](cfg.inputPartitions)
  private val outcome = new AtomicReference[BatchResult]()

  PlanStore.write(plans, Plan.initial(startTs, cfg.fixedLatenessMs, 1000))

  private val query: StreamingQuery = {
    // Local copies, so that Spark does not try to serialise this object.
    val (planDir, window, stats, size) = (plans, cfg.windowMs, routed, stored)
    input.toDS()
      .mapPartitions(AdaptiveJoin.route(_, planDir, stats))
      // Spark's own watermark follows the controller's: every tuple carries the logical watermark as
      // `clock`. It only drives timers. The 1 s delay stops Spark from ever dropping a tuple itself.
      .withWatermark("clock", "1 second")
      .groupByKey(r => GroupKey(r.key, r.salt))
      .flatMapGroupsWithState[JoinState, Joined](OutputMode.Append(), GroupStateTimeout.EventTimeTimeout()) {
        (_, rows, state) => AdaptiveJoin.join(rows, state, planDir, window, size)
      }
      .writeStream
      .queryName("adaptive")
      .option("checkpointLocation", s"$dir/adaptive")
      .foreachBatch((ds: Dataset[Joined], id: Long) => finishBatch(ds, id))
      .start()
  }

  /** Runs the batch, then writes the next batch's plan before Spark can start that batch. */
  private def finishBatch(ds: Dataset[Joined], batchId: Long): Unit = {
    routed.reset()
    val loads  = JoinSystem.consume(ds)
    val stats  = routed.value.asScala.foldLeft(RouterStats.Empty)(_ + _)
    val plan   = PlanStore.read(plans, batchId)
    val (st, next, changes) = controller.next(memory, plan, stats, features())
    memory = st
    PlanStore.write(plans, next)
    outcome.set(BatchResult(batchId, 0, JoinSystem.total(loads), loads, stored.value, stats.dropped,
      next.latenessMs, Some(next), changes))
  }

  def process(events: Seq[Event]): BatchResult = {
    val p = JoinSystem.runBatch(query, input, events)
    outcome.get.copy(durationMs = p.durationMs.get("triggerExecution"))
  }

  def stop(): Unit = query.stop()
}

object AdaptiveJoin {
  /** Share of R tuples looked at to find hot keys. */
  private val SampleMask = 7 // one in eight

  /** Where Spark's shuffle puts a group. Needed to spread a key's salts over distinct partitions. */
  def partitionOf(partitions: Int)(key: Long, salt: Int): Int =
    Pmod(new Murmur3Hash(Seq(Literal(key), Literal(salt))), Literal(partitions)).eval().asInstanceOf[Int]

  private def route(events: Iterator[Event], plans: String, stats: CollectionAccumulator[RouterStats]): Iterator[Routed] = {
    val (plan, router) = PlanStore.current(plans)
    var rows    = Array(0L, 0L)
    var newest  = Array(plan.maxTsR, plan.maxTsS)
    var dropped = 0L
    val delays  = mutable.HashMap.empty[Int, Long]
    val sample  = mutable.HashMap.empty[Long, Long]

    val out = events.flatMap { e =>
      rows(e.stream) += 1
      newest(e.stream) = math.max(newest(e.stream), e.ts)
      val b = DelayHistogram.bucket(newest(e.stream) - e.ts)
      delays(b) = delays.getOrElse(b, 0L) + 1
      if (e.stream == Streams.R && (Hash.mix(e.id) & SampleMask) == 0) sample(e.key) = sample.getOrElse(e.key, 0L) + 1
      if (router.isLate(e)) { dropped += 1; Nil } else router.route(e)
    }
    // Reported once the partition has been fully routed.
    out ++ new Iterator[Routed] {
      def hasNext: Boolean = {
        if (rows != null) {
          stats.add(RouterStats(rows(0), rows(1), dropped, newest(0), newest(1), DelayHistogram(delays.toMap), sample.toMap))
          rows = null; newest = null
        }
        false
      }
      def next(): Routed = Iterator.empty.next()
    }
  }

  private def join(rows: Iterator[Routed], state: GroupState[JoinState], plans: String, windowMs: Long,
      stored: LongAccumulator): Iterator[Joined] = {
    val plan   = PlanStore.current(plans)._1
    val before = state.getOption.getOrElse(JoinState.Empty)
    val out    = mutable.ArrayBuffer.empty[Joined]
    val after  = GroupJoin.step(before, rows, plan.watermark, windowMs, plan.paneMs)((r, s) => out += Joined(r, s))
    stored.add(after.size.toLong - before.size)
    if (after.size == 0) state.remove()
    else {
      state.update(after)
      // Wake up when the oldest pane expires, so keys that go quiet do not hold state for ever.
      val expiry = (after.r.iterator ++ after.s.iterator).map(_.maxTs).min + windowMs + 1
      state.setTimeoutTimestamp(math.max(expiry, state.getCurrentWatermarkMs() + 1))
    }
    out.iterator
  }
}
