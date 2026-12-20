package awj.demo

import java.io.{BufferedWriter, FileWriter}
import java.nio.file.{Files, Path}
import java.util.concurrent.{ConcurrentHashMap, LinkedBlockingQueue}

import org.json4s.{Formats, NoTypeHints}
import org.json4s.jackson.Serialization

object Json {
  implicit val formats: Formats = Serialization.formats(NoTypeHints)
  def write(a: AnyRef): String = Serialization.write(a)
}

/** One message to the browser: `event` is tick, status or clear. */
final case class Message(event: String, data: String)

/** Sends messages to every open browser tab, replays recent ones to new tabs, and records them. */
final class Hub(recordTo: Option[Path]) {
  private val HistoryTicks = 240
  private val clients      = ConcurrentHashMap.newKeySet[LinkedBlockingQueue[Message]]()
  private var ticks        = Vector.empty[Message]
  private var status       = Option.empty[Message]
  private val recorder = recordTo.map { p =>
    Files.createDirectories(p.getParent)
    new BufferedWriter(new FileWriter(p.toFile))
  }

  def publish(m: Message): Unit = synchronized {
    m.event match {
      case "tick"  => ticks = (ticks :+ m).takeRight(HistoryTicks)
      case "clear" => ticks = Vector.empty
      case _       => status = Some(m)
    }
    recorder.foreach { w => w.write(s"${m.event}\t${m.data}\n"); w.flush() }
    clients.forEach(_.add(m): Unit)
  }

  def subscribe(): LinkedBlockingQueue[Message] = synchronized {
    val q = new LinkedBlockingQueue[Message]()
    q.add(Message("clear", "{}"))
    (status.toVector ++ ticks).foreach(q.add)
    clients.add(q)
    q
  }

  def unsubscribe(q: LinkedBlockingQueue[Message]): Unit = clients.remove(q): Unit
}
