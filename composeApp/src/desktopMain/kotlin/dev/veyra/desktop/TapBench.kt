@file:Suppress("INVISIBLE_REFERENCE", "INVISIBLE_MEMBER")
package dev.veyra.desktop

import dev.veyra.app.AppContainer
import dev.veyra.app.AppInitialization
import dev.veyra.desktop.runtime.DesktopNativeRuntime
import dev.veyra.desktop.runtime.DesktopProcessContext
import dev.veyra.playback.PlaybackPhase
import dev.veyra.ui.music.MusicUiAction
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import java.nio.file.Path
import kotlin.system.exitProcess

/**
 * Measurement-only entry point (not shipped as the app main). Starts the real production
 * AppContainer and desktop services in-process, searches live YouTube, "taps" the first result
 * through the normal Play action and records elapsed milliseconds. Silent (null) audio output.
 *
 * Env: VEYRA_BENCH_DIR (data dir), VEYRA_BENCH_QUERY, VEYRA_BENCH_TAP_DELAY_MS (after Ready),
 * VEYRA_BENCH_OUT (result file, JSON line appended), VEYRA_BENCH_PREPARE=1 (one-time helper install, as the app's setup flow does).
 */
fun main() {
    val jvmStart = ProcessHandle.current().info().startInstant().map { it.toEpochMilli() }.orElse(System.currentTimeMillis())
    val dir = Path.of(System.getenv("VEYRA_BENCH_DIR") ?: error("VEYRA_BENCH_DIR"))
    val query = System.getenv("VEYRA_BENCH_QUERY") ?: "lofi hip hop radio"
    val tapDelay = (System.getenv("VEYRA_BENCH_TAP_DELAY_MS") ?: "3000").toLong()
    val out = System.getenv("VEYRA_BENCH_OUT")?.let { java.io.File(it) }
    val context = DesktopProcessContext.acquire(dir)
    DesktopNativeRuntime.initializeProcessPaths(context.dataDirectory)
    val lifetime = DesktopLifetime(context)
    val r = linkedMapOf<String, Any?>("tapDelayMs" to tapDelay, "query" to query)
    var code = 0
    try {
        runBlocking {
            val services = DesktopPlatformServices.create(context, true, onOwned = { lifetime.services = it })
            r["servicesCreatedMs"] = System.currentTimeMillis() - jvmStart
            if (System.getenv("VEYRA_BENCH_PREPARE") == "1") {
                val p0 = System.nanoTime()
                services.prepareMediaRuntime()
                r["prepareHelpersMs"] = (System.nanoTime() - p0) / 1_000_000
            }
            val app = AppContainer(services, lifetime.scope)
            lifetime.container = app
            app.initialize()
            val ready = withTimeoutOrNull(60_000) { app.initialization.first { it !is AppInitialization.Loading } }
            r["readyMs"] = System.currentTimeMillis() - jvmStart
            r["readyState"] = ready?.let { it::class.simpleName }
            if (System.getenv("VEYRA_BENCH_MODE") == "local") {
                // No YouTube traffic. Times work that sits in the first tap's path in the base build.
                delay(tapDelay)
                val v0 = System.nanoTime()
                val prepared = runCatching { services.prepareMediaRuntime() }
                r["prepareInstalledHelpersMs"] = (System.nanoTime() - v0) / 1_000_000
                r["prepareOk"] = prepared.isSuccess
                val w0 = System.nanoTime()
                val warm = runCatching { app.platform.youtube.prewarm() }
                r["prewarmMs"] = (System.nanoTime() - w0) / 1_000_000
                r["prewarmResult"] = warm.getOrNull()?.toString() ?: ("error:" + warm.exceptionOrNull()?.let { it::class.simpleName })
                val store = java.io.File(dir.toFile(), "cache/kmpyt-player-programs")
                r["programStoreFiles"] = store.walkTopDown().count { it.isFile }
                r["mediaRuntimeStatus"] = services.mediaRuntimeStatus?.value?.toString()
                return@runBlocking
            }
            if (System.getenv("VEYRA_BENCH_MODE") == "diag") {
                dev.veyra.source.youtube.DiagDebugHook.sink = { line -> System.err.println("DIAGDEBUG " + line.take(3500)) }
                // One bounded diagnosis: one search, one anonymous inspection of its first result, one Play.
                val page = app.platform.youtube.search(query, null)
                val first = page.items.firstOrNull()
                r["resultCount"] = page.items.size
                if (first != null) {
                    // Same HTTP client settings as DesktopYouTubeSource, one anonymous GET of the watch page, to capture the exception.
                    val probe = io.ktor.client.HttpClient(io.ktor.client.engine.cio.CIO) {
                        expectSuccess = false
                        followRedirects = false
                        install(io.ktor.client.plugins.HttpTimeout) { requestTimeoutMillis = 60_000; connectTimeoutMillis = 15_000; socketTimeoutMillis = 20_000 }
                        install(io.ktor.client.plugins.compression.ContentEncoding) { gzip(); deflate() }
                    }
                    try {
                        val resp = dev.kmpyt.extraction.KtorResearchTransport(probe, maximumBytes = 8_000_000).execute(
                            dev.kmpyt.extraction.ResearchRequest("GET", "https://www.youtube.com/watch?v=" + first.source.canonicalId.substringAfter("v=").take(11), mapOf("Accept" to "text/html"), stage = "youtube-watch"))
                        r["probeStatus"] = resp.status
                        r["probeChars"] = resp.body.length
                        r["probeLocation"] = resp.headers["location"]?.take(200)
                        r["probeTitle"] = Regex("<title>([^<]{0,120})").find(resp.body)?.groupValues?.get(1)
                    } catch (e: Throwable) {
                        r["probeError"] = e::class.qualifiedName + ": " + (e.message ?: "").take(300)
                        System.err.println("DIAGDEBUG probe " + e.stackTraceToString().lines().take(30).joinToString(" // "))
                    } finally { probe.close() }
                }
                if (first != null) {
                    val report = runCatching { app.platform.youtube.inspectSelected(first.source.canonicalId, true) }
                    report.getOrNull()?.let { rep ->
                        r["diagnostics"] = rep.diagnostics.joinToString(" | ") { "${it.stage}/${it.code}: ${it.message}" }
                        r["mediaCount"] = rep.media.size
                        r["representations"] = rep.media.sumOf { it.representations.size }
                        r["audioRepresentations"] = rep.media.sumOf { m -> m.representations.count { it.role == dev.kmpyt.extraction.TrackRole.AUDIO } }
                    }
                    report.exceptionOrNull()?.let { e ->
                        r["inspectError"] = e::class.simpleName
                        (e as? dev.veyra.model.VeyraException)?.let { r["inspectFailure"] = it.failure.toString() }
                    }
                    val t0 = System.nanoTime()
                    app.onMusicAction(MusicUiAction.Play(first))
                    withTimeoutOrNull(60_000) { app.playback.state.first { it.failure != null || (it.isPlaying && it.phase == PlaybackPhase.PLAYING) } }
                    r["playMs"] = (System.nanoTime() - t0) / 1_000_000
                    r["playFailure"] = app.playback.state.value.failure?.toString()
                    r["playPhase"] = app.playback.state.value.phase.toString()
                }
                return@runBlocking
            }
            delay(tapDelay)
            val s0 = System.nanoTime()
            val page = app.platform.youtube.search(query, null)
            r["searchMs"] = (System.nanoTime() - s0) / 1_000_000
            val item = page.items.firstOrNull()
            r["resultCount"] = page.items.size
            if (item == null) { r["error"] = "no_result"; code = 1; return@runBlocking }
            val t0 = System.nanoTime()
            app.onMusicAction(MusicUiAction.Play(item))
            val playing = withTimeoutOrNull(120_000) {
                app.playback.state.first { it.currentItem?.id == item.id && it.isPlaying && it.phase == PlaybackPhase.PLAYING }
            }
            r["tapToPlayingMs"] = if (playing != null) (System.nanoTime() - t0) / 1_000_000 else null
            r["failure"] = app.playback.state.value.failure?.code?.toString()
            delay(2000)
            val t = withTimeoutOrNull(5_000) { app.playback.startupTiming.first { it != null } }
            r["startupTiming"] = t?.toString()
            r["positionAfter2sMs"] = app.playback.state.value.positionMs
            if (playing == null) code = 1
        }
    } catch (e: Throwable) { r["error"] = e::class.simpleName; code = 1 }
    finally { runCatching { runBlocking { lifetime.close() } } }
    val json = r.entries.joinToString(",", "{", "}") { (k, v) -> "\"$k\":" + (if (v == null) "null" else if (v is Number) v.toString() else "\"" + v.toString().replace("\"", "'") + "\"") }
    println("TAPBENCH $json")
    out?.appendText(json + "\n")
    exitProcess(code)
}
