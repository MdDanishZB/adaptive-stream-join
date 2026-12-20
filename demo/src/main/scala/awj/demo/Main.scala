package awj.demo

import java.nio.file.{Files, Path, Paths}
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

object Main {
  private val usage =
    """Usage: ./run-demo.sh [--port N] [--replay FILE]
      |  --port N       serve the dashboard on this port (default 8080)
      |  --replay FILE  show a recorded session instead of running Spark""".stripMargin

  def main(args: Array[String]): Unit = {
    var port   = 8080
    var replay = Option.empty[Path]
    def parse(a: List[String]): Unit = a match {
      case "--port" :: n :: rest if n.toIntOption.exists(p => p > 0 && p < 65536) => port = n.toInt; parse(rest)
      case "--replay" :: f :: rest if Files.isRegularFile(Paths.get(f)) => replay = Some(Paths.get(f)); parse(rest)
      case "--replay" :: f :: _ => fail(s"No such recording: $f")
      case Nil       =>
      case other     => fail(if (other.head == "--help") usage else s"Unknown or incomplete option: ${other.mkString(" ")}\n$usage")
    }
    parse(args.toList)

    val runtime = Paths.get(".runtime")
    val stamp   = LocalDateTime.now.format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"))
    val hub     = new Hub(if (replay.isEmpty) Some(runtime.resolve("recordings").resolve(s"$stamp.tsv")) else None)
    val engine  = replay.map(new ReplayEngine(hub, _)).getOrElse(new LiveEngine(hub, runtime))
    try new Server(port, hub, engine).start()
    catch { case _: java.net.BindException => fail(s"Port $port is already in use. Try: ./run-demo.sh --port ${port + 1}") }
    println(s"\n  Dashboard: http://localhost:$port\n")
    engine.start()
  }

  private def fail(msg: String): Nothing = { System.err.println(msg); sys.exit(1) }
}
