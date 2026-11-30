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
import kotlinx.coroutines.launch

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
            if (System.getenv("VEYRA_BENCH_MODE") == "deck") {
                // Local synthetic sine WAV (generated here, no third-party media), real libmpv deck, silent output.
                // NOT the YouTube path. "Tap" = prepare helpers (as the base tap path does) + engine start + play.
                delay(tapDelay)
                val wav = java.io.File(dir.toFile(), "bench-sine.wav")
                if (!wav.exists()) {
                    val rate = 44100; val n = rate * 20
                    val bb = java.nio.ByteBuffer.allocate(44 + n * 2).order(java.nio.ByteOrder.LITTLE_ENDIAN)
                    bb.put("RIFF".toByteArray()).putInt(36 + n * 2).put("WAVEfmt ".toByteArray()).putInt(16).putShort(1).putShort(1)
                        .putInt(rate).putInt(rate * 2).putShort(2).putShort(16).put("data".toByteArray()).putInt(n * 2)
                    for (i in 0 until n) bb.putShort((kotlin.math.sin(2 * Math.PI * 440 * i / rate) * 8000).toInt().toShort())
                    wav.writeBytes(bb.array())
                }
                val tap0 = System.nanoTime()
                val p0 = System.nanoTime()
                val prepared = runCatching { services.prepareMediaRuntime() }
                r["tapPrepareHelpersMs"] = (System.nanoTime() - p0) / 1_000_000
                r["prepareOk"] = prepared.isSuccess
                val c0 = System.nanoTime()
                val deck = dev.veyra.desktop.audio.DesktopAudioEngine.createInternal(dev.veyra.desktop.runtime.DesktopRuntimeConfig(dir, true), true)
                r["deckCreateMs"] = (System.nanoTime() - c0) / 1_000_000
                val e0 = System.nanoTime()
                var readyAt = -1L; var playingAt = -1L
                val collector = launch(start = kotlinx.coroutines.CoroutineStart.UNDISPATCHED) {
                    deck.events.collect { ev ->
                        when (ev) {
                            is dev.veyra.playback.EngineEvent.Ready -> { if (readyAt < 0) readyAt = System.nanoTime(); deck.play(1) }
                            is dev.veyra.playback.EngineEvent.StateChanged -> if (ev.phase == dev.veyra.playback.EnginePhase.PLAYING && playingAt < 0) playingAt = System.nanoTime()
                            else -> Unit
                        }
                    }
                }
                deck.prepare(dev.veyra.desktop.audio.DesktopNativeInput.forLocalValidation(dev.veyra.playback.LocalMediaValidationInput(wav.absolutePath, dev.veyra.model.OfflineAssetKind.FILE, wav.length(), "audio/wav", null, null, null, 0)), 0, 1)
                var advancedAt = -1L
                val deadline = System.nanoTime() + 20_000_000_000L
                while (System.nanoTime() < deadline) {
                    if (deck.snapshot().positionMs > 100) { advancedAt = System.nanoTime(); break }
                    delay(5)
                }
                r["prepareToReadyMs"] = if (readyAt > 0) (readyAt - e0) / 1_000_000 else null
                r["prepareToPlayingMs"] = if (playingAt > 0) (playingAt - e0) / 1_000_000 else null
                r["prepareToPos100Ms"] = if (advancedAt > 0) (advancedAt - e0) / 1_000_000 else null
                r["tapToPos100Ms"] = if (advancedAt > 0) (advancedAt - tap0) / 1_000_000 else null
                collector.cancel()
                runCatching { deck.close() }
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
