package awj.demo

import java.net.{InetAddress, InetSocketAddress}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.{Executors, TimeUnit}

import awj.core.{Features, Workload}
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.json4s.Formats
import org.json4s.jackson.Serialization

final case class SettingsRequest(
    rate: Int, zipf: Double, lateFraction: Double, meanDelayMs: Int, panes: Boolean, skew: Boolean, lateness: Boolean)
final case class ActionRequest(action: String, baselineLatenessMs: Option[Long])

/** Serves the dashboard, streams ticks to it, and accepts its controls. Reachable from this machine only. */
final class Server(port: Int, hub: Hub, engine: Engine) {
  private implicit val formats: Formats = Json.formats
  private val http = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), port), 0)
  private val types = Map("html" -> "text/html", "css" -> "text/css", "js" -> "text/javascript", "svg" -> "image/svg+xml")

  def start(): Unit = {
    http.setExecutor(Executors.newCachedThreadPool { r => val t = new Thread(r, "http"); t.setDaemon(true); t })
    http.createContext("/api/stream", x => stream(x))
    http.createContext("/api/settings", x => post(x) { body =>
      val s = Serialization.read[SettingsRequest](body)
      def in(ok: Boolean, what: String) = if (!ok) throw new IllegalArgumentException(s"$what is out of range")
      in(s.rate >= 500 && s.rate <= 20000, "rate")
      in(s.zipf >= 0 && s.zipf <= 2, "skew")
      in(s.lateFraction >= 0 && s.lateFraction <= 0.5, "late share")
      in(s.meanDelayMs >= 0 && s.meanDelayMs <= 8000, "delay")
      engine.change(Workload(s.rate, s.zipf, s.lateFraction, s.meanDelayMs), Features(s.panes, s.skew, s.lateness))
    })
    http.createContext("/api/action", x => post(x) { body =>
      val a = Serialization.read[ActionRequest](body)
      (a.action, a.baselineLatenessMs) match {
        case ("restart", Some(ms)) if ms >= 500 && ms <= 30000 => engine.restart(ms)
        case ("restart", _) => throw new IllegalArgumentException("baseline lateness is out of range")
        case (name, _)      => engine.action(name)
      }
    })
    http.createContext("/", x => static(x))
    http.start()
  }

  private def post(x: HttpExchange)(handle: String => Unit): Unit =
    if (x.getRequestMethod != "POST") reply(x, 405, "text/plain", "POST only".getBytes(UTF_8))
    else try {
      handle(new String(x.getRequestBody.readAllBytes(), UTF_8))
      reply(x, 200, "application/json", "{}".getBytes(UTF_8))
    } catch {
      case e @ (_: IllegalArgumentException | _: org.json4s.MappingException | _: com.fasterxml.jackson.core.JacksonException) =>
        reply(x, 400, "text/plain", String.valueOf(e.getMessage).getBytes(UTF_8))
    }

  private def stream(x: HttpExchange): Unit = {
    x.getResponseHeaders.add("Content-Type", "text/event-stream")
    x.getResponseHeaders.add("Cache-Control", "no-store")
    x.sendResponseHeaders(200, 0)
    val q   = hub.subscribe()
    val out = x.getResponseBody
    try while (true) {
      val m = q.poll(10, TimeUnit.SECONDS)
      out.write((if (m == null) ": still here\n\n" else s"event: ${m.event}\ndata: ${m.data}\n\n").getBytes(UTF_8))
      if (q.isEmpty) out.flush()
    } catch { case _: java.io.IOException => () } // the tab was closed
    finally { hub.unsubscribe(q); x.close() }
  }

  private def static(x: HttpExchange): Unit = {
    val path = x.getRequestURI.getPath match { case "/" => "/index.html"; case p => p }
    val in   = if (path.matches("/[a-z-]+\\.[a-z]+")) getClass.getResourceAsStream("/web" + path) else null
    if (in == null) reply(x, 404, "text/plain", "Not found".getBytes(UTF_8))
    else try reply(x, 200, types.getOrElse(path.split('.').last, "application/octet-stream") + "; charset=utf-8", in.readAllBytes())
    finally in.close()
  }

  private def reply(x: HttpExchange, code: Int, tpe: String, body: Array[Byte]): Unit = {
    x.getResponseHeaders.add("Content-Type", tpe)
    x.getResponseHeaders.add("Cache-Control", "no-store")
    x.sendResponseHeaders(code, if (body.isEmpty) -1 else body.length.toLong)
    x.getResponseBody.write(body)
    x.close()
  }
}
