package awj.spark

import java.util.concurrent.atomic.AtomicReference

import awj.core._
import org.apache.spark.TaskContext
import org.apache.spark.sql.{Dataset, SparkSession}
import org.apache.spark.sql.streaming.{StreamingQuery, StreamingQueryProgress}
import org.apache.spark.sql.execution.streaming.MemoryStream

/** Settings both systems share. */
final case class JoinConfig(windowMs: Long, partitions: Int, fixedLatenessMs: Long, inputPartitions: Int = 4)

/** Work done by one partition: tuples shuffled to it, matches it produced and time it took. */
final case class PartitionLoad(partition: Int, rows: Long, matches: Long, fingerprint: Long, ms: Double) {
  def work: Long = rows + matches
}

final case class BatchResult(
    batchId: Long,
    durationMs: Long,
    matches: Matches,
    partitions: Seq[PartitionLoad],
    stateRows: Long,
    dropped: Long,
    latenessMs: Long,
    plan: Option[Plan],
    changes: Seq[Change])

/** A running streaming join that is fed one batch at a time. */
trait JoinSystem {
  def process(events: Seq[Event]): BatchResult
  def stop(): Unit
}

object JoinSystem {

  /** Uses the cluster chosen by spark-submit if there is one, and this machine's cores otherwise. */
  def session(localCores: Int, partitions: Int, scratchDir: String = System.getProperty("java.io.tmpdir")): SparkSession = {
    val builder = SparkSession.builder().appName("Adaptive windowed stream join")
    val placed =
      if (sys.props.contains("spark.master")) builder
      else builder
        .master(s"local[$localCores]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.local.dir", scratchDir)
    val spark = placed
      .config("spark.sql.shuffle.partitions", partitions.toLong)
      // The state store is left at Spark's default. RocksDB made the baseline up to twice as slow here
      // and ours no faster, so it would have flattered our operator.
      .config("spark.sql.streaming.minBatchesToRetain", 5L)
      // One batch per tick for both systems: clean-up happens in the next data batch instead.
      .config("spark.sql.streaming.noDataMicroBatches.enabled", false)
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark
  }

  /**
    * The sink, identical for both systems: one action that consumes every match and reduces it to a
    * count and fingerprint, alongside how much work each partition did.
    */
  private[spark] def consume(matches: Dataset[Joined]): Seq[PartitionLoad] = {
    import matches.sparkSession.implicits._
    matches.mapPartitions { it =>
      val start = System.nanoTime()
      var n     = 0L
      var sum   = 0L
      it.foreach { m => n += 1; sum += Hash.pair(m.rId, m.sId) }
      val ctx = TaskContext.get()
      Iterator(PartitionLoad(ctx.partitionId(), ctx.taskMetrics().shuffleReadMetrics.recordsRead, n, sum,
        (System.nanoTime() - start) / 1e6))
    }.collect().toSeq.sortBy(_.partition)
  }

  private[spark] def total(loads: Seq[PartitionLoad]): Matches =
    loads.foldLeft(Matches.Empty)((m, l) => m + Matches(l.matches, l.fingerprint))

  /** Feeds one batch, waits for it, and returns Spark's own report of it. */
  private[spark] def runBatch(query: StreamingQuery, input: MemoryStream[Event], events: Seq[Event]): StreamingQueryProgress = {
    // Spark also reports idle checks, under the ID of the batch still to come; those have no rows.
    def finished = query.recentProgress.filter(_.numInputRows > 0)
    val before   = finished.lastOption.map(_.batchId).getOrElse(-1L)
    input.addData(events)
    // processAllAvailable can return early if Spark was just checking for data as we added it, so
    // repeat until the batch has been reported. It throws if the query has failed.
    val deadline = System.nanoTime() + 120L * 1000 * 1000 * 1000
    var done     = Array.empty[StreamingQueryProgress]
    while (done.isEmpty) {
      if (System.nanoTime() > deadline) throw new IllegalStateException(s"${query.name}: batch did not finish in 2 minutes")
      if (!query.isActive) throw query.exception.getOrElse(new IllegalStateException(s"${query.name}: query has stopped"))
      query.processAllAvailable()
      done = finished.filter(_.batchId > before)
    }
    if (done.length > 1) throw new IllegalStateException(s"${query.name}: one tick was split into ${done.length} batches")
    done.head
  }
}

/** Spark's built-in stream-stream join with a fixed window and watermark. */
final class BaselineJoin(spark: SparkSession, cfg: JoinConfig, dir: String) extends JoinSystem {
  import spark.implicits._
  private implicit val sql: org.apache.spark.sql.SQLContext = spark.sqlContext

  private val input = MemoryStream[Event](cfg.inputPartitions)
  private val loads = new AtomicReference[Seq[PartitionLoad]](Nil)

  private val query: StreamingQuery = {
    def side(stream: Int, p: String) = input.toDF()
      .where($"stream" === stream)
      .select($"id".as(s"${p}Id"), $"key".as(s"${p}Key"), org.apache.spark.sql.functions.timestamp_millis($"ts").as(s"${p}Ts"))
      .withWatermark(s"${p}Ts", s"${cfg.fixedLatenessMs} milliseconds")

    val window = org.apache.spark.sql.functions.expr(s"INTERVAL '${cfg.windowMs / 1000.0}' SECOND")
    side(Streams.R, "r")
      .join(side(Streams.S, "s"), $"rKey" === $"sKey" && $"sTs" >= $"rTs" - window && $"sTs" <= $"rTs" + window)
      .select($"rId", $"sId").as[Joined]
      .writeStream
      .queryName("baseline")
      .option("checkpointLocation", s"$dir/baseline")
      .foreachBatch((ds: Dataset[Joined], _: Long) => loads.set(JoinSystem.consume(ds)))
      .start()
  }

  def process(events: Seq[Event]): BatchResult = {
    val p  = JoinSystem.runBatch(query, input, events)
    val op = p.stateOperators.head
    BatchResult(p.batchId, p.durationMs.get("triggerExecution"), JoinSystem.total(loads.get), loads.get,
      op.numRowsTotal, op.numRowsDroppedByWatermark, cfg.fixedLatenessMs, None, Nil)
  }

  def stop(): Unit = query.stop()
}
