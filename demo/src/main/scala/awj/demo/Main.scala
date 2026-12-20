package awj.demo

import java.nio.file.{Files, Path, Paths}
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

object Main {
  private val usage =
    """Usage: ./run-demo.sh [--port N] [--replay FILE] [--host ADDRESS] [--state-dir URI] [--tick-seconds N]
      |  --port N          serve the dashboard on this port (default 8080)
      |  --replay FILE     show a recorded session instead of running Spark
      |  --host ADDRESS    address to listen on (default 127.0.0.1, this machine only)
      |  --state-dir URI   where Spark keeps its state (default .runtime/state)
      |  --tick-seconds N  seconds of data in each batch, 1 to 10 (default 1)""".stripMargin

  def main(args: Array[String]): Unit = {
    var port   = 8080
    var replay = Option.empty[Path]
    var host   = "127.0.0.1"
    var tick   = 1
    val runtime  = Paths.get(".runtime")
    var stateDir = runtime.resolve("state").toUri.toString
    def parse(a: List[String]): Unit = a match {
      case "--port" :: n :: rest if n.toIntOption.exists(p => p > 0 && p < 65536) => port = n.toInt; parse(rest)
      case "--replay" :: f :: rest if Files.isRegularFile(Paths.get(f)) => replay = Some(Paths.get(f)); parse(rest)
      case "--host" :: h :: rest      => host = h; parse(rest)
      case "--state-dir" :: d :: rest => stateDir = d; parse(rest)
      case "--tick-seconds" :: n :: rest if n.toIntOption.exists(s => s >= 1 && s <= 10) => tick = n.toInt; parse(rest)
      case "--replay" :: f :: _ => fail(s"No such recording: $f")
      case Nil       =>
      case other     => fail(if (other.head == "--help") usage else s"Unknown or incomplete option: ${other.mkString(" ")}\n$usage")
    }
    parse(args.toList)

    val stamp   = LocalDateTime.now.format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"))
    val hub     = new Hub(if (replay.isEmpty) Some(runtime.resolve("recordings").resolve(s"$stamp.tsv")) else None)
    val engine  = replay.map(new ReplayEngine(hub, _)).getOrElse(new LiveEngine(hub, stateDir, runtime.resolve("spark"), tick))
    try new Server(host, port, hub, engine).start()
    catch { case _: java.net.BindException => fail(s"Port $port is already in use. Try: ./run-demo.sh --port ${port + 1}") }
    println(s"\n  Dashboard: http://localhost:$port\n")
    engine.start()
  }

  private def fail(msg: String): Nothing = { System.err.println(msg); sys.exit(1) }
}
