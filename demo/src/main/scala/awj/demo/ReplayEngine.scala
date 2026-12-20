package awj.demo

import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters._

import awj.core.{Features, Workload}

/** Plays a recorded live session back at one tick per second. The dashboard labels it as a recording. */
final class ReplayEngine(hub: Hub, file: Path) extends Engine {
  @volatile private var paused = false
  @volatile private var again  = false

  def start(): Unit = new Thread(() => loop(), "demo-replay").start()

  private def loop(): Unit = {
    val messages = Files.readAllLines(file).asScala.toVector.map { l =>
      val i = l.indexOf('\t')
      Message(l.take(i), l.drop(i + 1).replace("\"mode\":\"live\"", "\"mode\":\"replay\""))
    }
    // Start at the first run shown on screen, skipping Spark's start-up.
    val shown = messages.drop(messages.indexWhere(_.event == "clear"))
    while (true) {
      again = false
      val it = shown.iterator
      while (it.hasNext && !again) {
        val m = it.next()
        while (paused && !again) Thread.sleep(50)
        hub.publish(m)
        if (m.event == "tick") Thread.sleep(1000)
      }
      while (!again) Thread.sleep(100)
    }
  }

  def action(name: String): Unit = name match {
    case "pause"  => paused = true
    case "resume" => paused = false
    case "guide"  => paused = false; again = true
    case _        => throw new IllegalArgumentException("not available in a recording")
  }
  def change(w: Workload, f: Features): Unit = throw new IllegalArgumentException("not available in a recording")
  def restart(ms: Long): Unit                = throw new IllegalArgumentException("not available in a recording")
}
