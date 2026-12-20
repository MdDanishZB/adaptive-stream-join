package awj.spark

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.ConcurrentHashMap

import awj.core.{Plan, Router}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.json4s.{Formats, NoTypeHints}
import org.json4s.jackson.Serialization

/**
  * Hands each micro-batch its settings, as one JSON file per batch in any Hadoop file system.
  *
  * The driver writes the plan for batch N+1 before batch N is allowed to finish, so a batch can never
  * start without its plan. Tasks look it up by batch ID and fail if it is missing: guessing would let
  * tasks of one batch route tuples differently and lose matches.
  */
object PlanStore {
  private implicit val formats: Formats = Serialization.formats(NoTypeHints)
  private val cache = new ConcurrentHashMap[(String, Long), (Plan, Router)]()

  private def path(dir: String, batchId: Long) = new Path(dir, f"$batchId%08d.json")

  /** Writes the plan unless one already exists: a replayed batch must see its original settings. */
  def write(dir: String, plan: Plan): Unit = {
    val p  = path(dir, plan.batchId)
    val fs = p.getFileSystem(new Configuration())
    if (!fs.exists(p)) {
      val tmp = new Path(dir, s".${p.getName}.tmp")
      val out = fs.create(tmp, true)
      try out.write(Serialization.write(plan).getBytes(UTF_8)) finally out.close()
      if (!fs.rename(tmp, p)) throw new java.io.IOException(s"could not write $p")
    }
    cache.keySet.removeIf(k => k._1 == dir && k._2 < plan.batchId - 3): Unit
  }

  def read(dir: String, batchId: Long): Plan = entry(dir, batchId)._1

  /** The plan and router for the batch the calling task belongs to. */
  def current(dir: String): (Plan, Router) = entry(dir, BatchContext.batchId)

  private def entry(dir: String, batchId: Long): (Plan, Router) =
    cache.computeIfAbsent((dir, batchId), _ => {
      val p    = path(dir, batchId)
      val in   = p.getFileSystem(new Configuration()).open(p)
      val plan = try Serialization.read[Plan](new String(in.readAllBytes(), UTF_8)) finally in.close()
      (plan, new Router(plan))
    })
}
