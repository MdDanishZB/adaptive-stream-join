package awj.spark

import org.apache.spark.TaskContext

/** Tells a running task which micro-batch it belongs to. */
object BatchContext {
  // Internal to Spark (MicroBatchExecution.BATCH_ID_KEY), hence the pinned version in build.sbt.
  private val Key = "streaming.sql.batchId"

  def batchId: Long =
    Option(TaskContext.get()).flatMap(c => Option(c.getLocalProperty(Key))).map(_.toLong)
      .getOrElse(throw new IllegalStateException("not running inside a streaming micro-batch"))
}
