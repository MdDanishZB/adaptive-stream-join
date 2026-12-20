package awj.demo

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path

import awj.core._
import awj.spark._

/** What the dashboard can ask for. */
trait Engine {
  def start(): Unit
  def change(workload: Workload, features: Features): Unit
  def action(name: String): Unit
  def restart(baselineLatenessMs: Long): Unit
}

/**
  * Feeds the same events to both joins, one tick of event time at a time. The joins run one after the
  * other, so each has all the cores to itself, and they swap order every tick.
  *
  * @param stateDir   where Spark keeps checkpoints, join state and plans; any Hadoop file system
  * @param scratchDir local directory for Spark's temporary files when not on a cluster
  * @param tickSeconds how much data goes into each batch
  */
final class LiveEngine(hub: Hub, stateDir: String, scratchDir: java.nio.file.Path, tickSeconds: Int) extends Engine {
  private val LocalCores = 4
  private val WindowMs   = 10000L
  private val Partitions = 8
  private val Keys       = 25000
  private val TickMs     = tickSeconds * 1000
  private val MaxDelayMs = 20000
  private val StartTs    = 1767225600000L // 2026-01-01T00:00:00Z

  private val calm  = Workload(5000, 0, 0, 0)
  private val allOn = Features(panes = true, skew = true, lateness = true)

  // Written by HTTP threads, read by the engine thread.
  @volatile private var workload     = calm
  @volatile private var features     = allOn
  @volatile private var paused       = false
  @volatile private var latenessMs   = 10000L
  @volatile private var resetWanted  = false
  @volatile private var guideWanted  = false
  @volatile private var guideStopped = false
  private var guide = Option.empty[(Int, Int)] // step, ticks left

  private var phase   = "starting"
  private var message = "Starting Spark"
  private lazy val spark = JoinSystem.session(LocalCores, Partitions, scratchDir.toAbsolutePath.toString)

  private final class Run(dir: String, seed: Long) {
    private val cfg    = JoinConfig(WindowMs, Partitions, latenessMs)
    private val source = new WorkloadSource(seed, Keys, StartTs, MaxDelayMs)
    private val oracle = new Oracle(WindowMs, MaxDelayMs.toLong)
    private val base   = new BaselineJoin(spark, cfg, s"$dir/b")
    private val adapt  = new AdaptiveJoin(spark, cfg, s"$dir/a", StartTs, () => features)
    private var tick   = 0

    def step(w: Workload): TickView = {
      val used   = features
      val events = source.tick(w, TickMs)
      val truth  = oracle.add(events)
      val (b, a) =
        if (tick % 2 == 0) { val x = base.process(events); (x, adapt.process(events)) }
        else { val y = adapt.process(events); (base.process(events), y) }
      tick += 1
      val plan = a.plan.get
      TickView(tick, w, used, guide.map(g => Guide.Steps(g._1).title), events.size, truth.count, view(b, truth), view(a, truth),
        AdaptiveView(plan.paneMs,
          plan.route.hot.map(h => HotKeyView(h.key, h.share, h.salts.map(AdaptiveJoin.partitionOf(Partitions)(h.key, _)))),
          plan.routes.size, a.changes.map(c => ChangeView(c.setting, c.text))))
    }

    private def view(r: BatchResult, truth: Matches) =
      SystemView(r.durationMs, r.matches.count, r.matches == truth, r.stateRows, r.dropped, r.latenessMs,
        r.partitions.map(_.work), r.partitions.map(p => math.rint(p.ms * 10) / 10))

    def stop(): Unit = { base.stop(); adapt.stop(); delete(dir) }
  }

  @volatile private var stopping = false

  def start(): Unit = {
    // Nothing needs saving on Ctrl-C, so leave at once rather than let Spark log its interrupted batch.
    sys.addShutdownHook { stopping = true; Runtime.getRuntime.halt(0) }
    val t = new Thread(() =>
      try loop() catch {
        case _: Throwable if stopping => ()
        case e: Throwable =>
          e.printStackTrace()
          phase = "error"; message = s"${e.getClass.getSimpleName}: ${e.getMessage}"
          announce()
      }, "demo-engine")
    t.start()
  }

  def change(w: Workload, f: Features): Unit = {
    workload = w; features = f; guideStopped = true
    announce()
  }

  def action(name: String): Unit = {
    name match {
      case "pause"  => paused = true
      case "resume" => paused = false
      case "guide"  => paused = false; guideWanted = true; resetWanted = true
      case "stop-guide" => guideStopped = true
      case other    => throw new IllegalArgumentException(s"unknown action: $other")
    }
    announce()
  }

  def restart(ms: Long): Unit = { latenessMs = ms; paused = false; guideStopped = true; resetWanted = true }

  private def loop(): Unit = {
    delete(stateDir)
    delete(scratchDir.toUri.toString)
    announce()
    warmUp()
    phase = "running"; message = ""
    var runs = 0
    while (true) {
      resetWanted = false
      hub.publish(Message("clear", "{}"))
      if (guideWanted) { guideWanted = false; guideStopped = false; enter(0) } else guide = None
      announce()
      runs += 1
      val run = new Run(s"$stateDir/run-$runs", seed = 42)
      try while (!resetWanted) {
        if (paused) Thread.sleep(100)
        else {
          val began = System.nanoTime()
          advanceGuide()
          hub.publish(Message("tick", Json.write(run.step(workload))))
          if (guide.isDefined) announce()
          Thread.sleep(math.max(0L, TickMs - (System.nanoTime() - began) / 1000000))
        }
      } finally run.stop()
    }
  }

  // The first batches in a fresh JVM are many times slower; get them over with before showing numbers.
  private def warmUp(): Unit = {
    phase = "warming"
    val run = new Run(s"$stateDir/warm-up", seed = 1)
    val n   = 12
    try for (i <- 1 to n) {
      message = s"Warming up Spark ($i of $n)"
      announce()
      run.step(Workload(5000, if (i > 5) 1.5 else 0, if (i > 5) 0.1 else 0, 2000)): Unit
    } finally run.stop()
  }

  private def enter(step: Int): Unit = {
    val s = Guide.Steps(step)
    workload = s.workload; features = s.features
    guide = Some((step, s.seconds / tickSeconds))
  }

  private def advanceGuide(): Unit = {
    if (guideStopped) { guide = None; guideStopped = false }
    guide.foreach {
      case (i, 0) if i + 1 < Guide.Steps.size => enter(i + 1)
      case (_, 0) => guide = None; workload = calm; features = allOn
      case _      =>
    }
    guide = guide.map { case (i, left) => (i, left - 1) }
  }

  private def announce(): Unit = {
    val g = guide.map { case (i, left) =>
      val s = Guide.Steps(i)
      GuideView(i + 1, Guide.Steps.size, s.title, s.caption, left, s.seconds / tickSeconds)
    }
    hub.publish(Message("status", Json.write(StatusView("live", if (phase == "running" && paused) "paused" else phase, message,
      workload, features, latenessMs, WindowMs, Partitions, Keys, tickSeconds, place, g, links))))
  }

  private def onYarn = spark.sparkContext.master == "yarn"

  private def place: String =
    if (phase == "starting") ""
    else if (onYarn) {
      val conf = spark.sparkContext.getConf
      val (n, cores) = (spark.sparkContext.statusTracker.getExecutorInfos.length - 1, conf.getInt("spark.executor.cores", 1))
      s"$n executors with $cores cores each on YARN, state in HDFS"
    } else s"$LocalCores cores, Spark local mode"

  // On the cluster, Spark's own page is reached through YARN. These ports are published by compose.yaml.
  private def links: Seq[Link] =
    if (phase == "starting") Nil
    else if (onYarn) Seq(
      Link("Spark", s"http://localhost:8088/proxy/${spark.sparkContext.applicationId}/"),
      Link("YARN", "http://localhost:8088/cluster"), Link("HDFS", "http://localhost:9870/explorer.html"))
    else spark.sparkContext.uiWebUrl.map(Link("Spark", _)).toSeq

  private def delete(dir: String): Unit = {
    val p = new Path(dir)
    p.getFileSystem(new Configuration()).delete(p, true): Unit
  }
}
