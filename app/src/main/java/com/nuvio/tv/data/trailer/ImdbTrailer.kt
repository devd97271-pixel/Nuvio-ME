package com.nuvio.tv.data.trailer

import android.os.SystemClock
import android.util.Log
import com.google.gson.JsonElement
import com.google.gson.JsonObject
import com.google.gson.JsonParser
import com.nuvio.tv.core.network.IPv4FirstDns
import com.nuvio.tv.core.network.NoDelaySocketFactory
import java.io.IOException
import java.net.URI
import java.net.URLDecoder
import java.time.Clock
import java.util.Base64
import java.util.concurrent.TimeUnit
import javax.inject.Inject
import javax.inject.Singleton
import kotlin.coroutines.resume
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.Call
import okhttp3.Callback
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response

/** A title's main trailer straight from IMDb's data service, without loading the title page. */
@Singleton
class ImdbTrailerApi internal constructor(
    private val client: OkHttpClient,
    private val endpoint: String,
    private val budgetMs: Long,
    now: () -> Long
) {
    @Inject constructor() : this(
        OkHttpClient.Builder().dns(IPv4FirstDns()).socketFactory(NoDelaySocketFactory).connectTimeout(3, TimeUnit.SECONDS)
            .readTimeout(3, TimeUnit.SECONDS).callTimeout(4, TimeUnit.SECONDS).build(),
        ENDPOINT,
        BUDGET_MS,
        SystemClock::elapsedRealtime
    )

    private val backoff = ImdbApiBackoff(now)

    private sealed interface Outcome {
        data class Answer(val body: String) : Outcome
        data object Refused : Outcome
        data object Failed : Outcome
    }

    internal suspend fun primaryVideo(imdbId: String): ImdbTrailerData.Result {
        require(Regex("tt\\d+").matches(imdbId))
        if (!backoff.allowed()) return ImdbTrailerData.Result.Pending
        val request = Request.Builder().url(endpoint)
            .header("x-imdb-client-name", CLIENT_NAME)
            .post(requestBody(imdbId).toRequestBody("application/json".toMediaType()))
            .build()
        return when (val outcome = withTimeoutOrNull(budgetMs) { post(request) } ?: Outcome.Failed) {
            Outcome.Refused -> ImdbTrailerData.Result.Pending.also { backoff.refused() }
            Outcome.Failed -> ImdbTrailerData.Result.Pending.also { backoff.failed() }
            is Outcome.Answer -> {
                val result = ImdbTrailerData.parse(outcome.body, true)
                when {
                    result != ImdbTrailerData.Result.Pending -> backoff.succeeded()
                    hasErrors(outcome.body) -> backoff.refused()
                }
                result
            }
        }
    }

    private suspend fun post(request: Request): Outcome = suspendCancellableCoroutine { continuation ->
        val call = client.newCall(request)
        continuation.invokeOnCancellation { call.cancel() }
        call.enqueue(object : Callback {
            override fun onFailure(call: Call, e: IOException) {
                if (continuation.isActive) continuation.resume(Outcome.Failed)
            }
            override fun onResponse(call: Call, response: Response) {
                val outcome = response.use {
                    if (!it.isSuccessful) Outcome.Refused
                    else runCatching { it.body?.string() }.getOrNull()?.let(Outcome::Answer) ?: Outcome.Failed
                }
                if (continuation.isActive) continuation.resume(outcome)
            }
        })
    }

    internal companion object {
        const val ENDPOINT = "https://api.graphql.imdb.com/"
        const val CLIENT_NAME = "nuvio-tv"
        const val BUDGET_MS = 4_000L
        private const val QUERY = "query TitleTrailer(\$id: ID!) { title(id: \$id) { primaryVideos(first: 1) " +
            "{ edges { node { id playbackURLs { url videoMimeType videoDefinition } } } } } }"

        fun requestBody(imdbId: String): String = JsonObject().apply {
            addProperty("query", QUERY)
            add("variables", JsonObject().apply { addProperty("id", imdbId) })
        }.toString()

        private fun hasErrors(body: String): Boolean = runCatching {
            JsonParser.parseString(body).asJsonObject.get("errors")?.isJsonArray == true
        }.getOrDefault(false)
    }
}

internal class ImdbApiBackoff(private val now: () -> Long) {
    private var failures = 0
    private var pausedUntilMs = Long.MIN_VALUE

    @Synchronized fun allowed(): Boolean = now() >= pausedUntilMs

    @Synchronized fun succeeded() { failures = 0 }

    @Synchronized fun refused() {
        failures = 0
        pausedUntilMs = now() + REFUSAL_PAUSE_MS
    }

    @Synchronized fun failed() {
        if (++failures < FAILURES_BEFORE_PAUSE) return
        failures = 0
        pausedUntilMs = now() + FAILURE_PAUSE_MS
    }

    companion object {
        const val REFUSAL_PAUSE_MS = 30 * 60_000L
        const val FAILURE_PAUSE_MS = 5 * 60_000L
        const val FAILURES_BEFORE_PAUSE = 2
    }
}

internal object ImdbTrailerData {
    data class Encoding(val url: String, val height: Int, val mp4: Boolean, val hls: Boolean = false)
    data class Video(val id: String, val encodings: List<Encoding>)
    sealed interface Result {
        data class Found(val video: Video) : Result
        data object Missing : Result
        data object Pending : Result
    }

    fun parse(json: String?, titlePage: Boolean): Result = runCatching {
        val root = JsonParser.parseString(json ?: return Result.Pending).asJsonObject
        when (root.string("status")) {
            "missing" -> Result.Missing
            "found" -> video(root.getAsJsonObject("video"))
            else -> if (titlePage) {
                val primary = findPrimary(root) ?: return Result.Pending
                val edges = primary.getAsJsonArray("edges") ?: return Result.Pending
                if (edges.size() == 0) Result.Missing
                else video(edges[0].asJsonObject.getAsJsonObject("node"))
            } else {
                val page = root.getAsJsonObject("props")?.getAsJsonObject("pageProps")
                video(page?.getAsJsonObject("videoPlaybackData")?.getAsJsonObject("video"))
            }
        }
    }.getOrDefault(Result.Pending)

    private fun video(node: JsonObject?): Result {
        node ?: return Result.Pending
        val id = node.string("id") ?: return Result.Pending
        if (!Regex("vi\\d{6,}").matches(id)) return Result.Pending
        val encodings = node.getAsJsonArray("playbackURLs")?.mapNotNull { element ->
            val e = element.asJsonObject
            val url = e.string("url")?.replace("&amp;", "&") ?: return@mapNotNull null
            if (!url.startsWith("https://")) return@mapNotNull null
            val definition = e.string("videoDefinition")
                ?: e.getAsJsonObject("displayName")?.string("value") ?: e.string("definition").orEmpty()
            val mime = e.string("videoMimeType") ?: e.string("mimeType").orEmpty()
            val hls = mime.contains("m3u8", true) || url.contains(".m3u8", true)
            Encoding(url, height(definition), !hls && (mime.contains("mp4", true) || url.contains(".mp4", true)), hls)
        }.orEmpty()
        return Result.Found(Video(id, encodings))
    }

    fun bestMp4(video: Video): Encoding? = video.encodings
        .filter { it.mp4 && it.height >= 720 }.maxByOrNull { it.height }

    fun bestLowResolutionMp4(video: Video): Encoding? = video.encodings
        .filter { it.mp4 && it.height < 720 }.maxByOrNull { it.height }

    fun height(label: String): Int {
        val value = label.trim().uppercase().removePrefix("DEF_")
        return when (value) {
            "4K", "UHD" -> 2160
            "2K", "QHD" -> 1440
            "FHD", "FULLHD", "FULL HD" -> 1080
            "HD" -> 720
            "SD" -> 480
            else -> Regex("\\d{3,4}").find(value)?.value?.toIntOrNull() ?: 0
        }
    }

    private fun findPrimary(value: JsonElement): JsonObject? {
        if (value.isJsonObject) {
            val obj = value.asJsonObject
            obj.get("primaryVideos")?.takeIf { it.isJsonObject }?.let { return it.asJsonObject }
            obj.entrySet().forEach { (_, child) -> findPrimary(child)?.let { return it } }
        } else if (value.isJsonArray) {
            value.asJsonArray.forEach { child -> findPrimary(child)?.let { return it } }
        }
        return null
    }

    private fun JsonObject.string(key: String): String? = get(key)
        ?.takeIf { it.isJsonPrimitive }?.asString?.takeIf { it.isNotBlank() }
}

@Singleton
class ImdbStreamSelector @Inject constructor() {
    private val client = OkHttpClient.Builder().dns(IPv4FirstDns()).socketFactory(NoDelaySocketFactory).connectTimeout(2, TimeUnit.SECONDS)
        .readTimeout(2, TimeUnit.SECONDS).callTimeout(2, TimeUnit.SECONDS).build()

    internal data class Selection(
        val source: TrailerPlaybackSource?,
        val complete: Boolean,
        val lowResolution: TrailerPlaybackSource? = null
    )

    internal suspend fun select(
        video: ImdbTrailerData.Video,
        loadManifest: suspend (String) -> String? = { fetch(it) }
    ): Selection = withContext(Dispatchers.IO) {
        val mp4 = ImdbTrailerData.bestMp4(video)
        if (mp4 != null && mp4.height >= 2160) return@withContext Selection(TrailerPlaybackSource(mp4.url), true)
        var best = mp4?.let { TrailerPlaybackSource(it.url) }
        var height = mp4?.height ?: 0
        var complete = true
        val finished = withTimeoutOrNull(2_000L) {
            for (encoding in video.encodings.filter { it.hls }.distinctBy { it.url }.take(2)) {
                val manifest = loadManifest(encoding.url)
                if (manifest == null) { complete = false; continue }
                val manifestHeight = highestManifestResolution(manifest)
                if (manifestHeight == 0) complete = false
                if (manifestHeight >= 720 && manifestHeight > height) {
                    best = TrailerPlaybackSource(encoding.url)
                    height = manifestHeight
                }
            }
            true
        }
        val settled = complete && finished == true
        val lowResolution = if (best == null && settled) {
            ImdbTrailerData.bestLowResolutionMp4(video)?.let { TrailerPlaybackSource(it.url) }
        } else null
        Selection(best, settled, lowResolution)
    }

    private suspend fun fetch(url: String): String? = suspendCancellableCoroutine { continuation ->
        val call = client.newCall(Request.Builder().url(url).build())
        continuation.invokeOnCancellation { call.cancel() }
        call.enqueue(object : Callback {
            override fun onFailure(call: Call, e: IOException) {
                if (continuation.isActive) continuation.resume(null)
            }
            override fun onResponse(call: Call, response: Response) {
                val body = response.use {
                    if (!it.isSuccessful) null else runCatching {
                        val stream = it.body?.byteStream()
                        if (stream == null) null else {
                            val buffer = ByteArray(8 * 1024)
                            val output = java.io.ByteArrayOutputStream()
                            while (output.size() <= 256 * 1024) {
                                val read = stream.read(buffer)
                                if (read < 0) break
                                output.write(buffer, 0, read)
                            }
                            if (output.size() > 256 * 1024) null else output.toString("UTF-8")
                        }
                    }.getOrNull()
                }
                if (continuation.isActive) continuation.resume(body)
            }
        })
    }

    internal companion object {
        fun highestManifestResolution(manifest: String): Int {
            if (!manifest.trimStart().startsWith("#EXTM3U")) return 0
            val lines = manifest.lineSequence().map { it.trim() }.toList()
            return lines.indices.filter { lines[it].startsWith("#EXT-X-STREAM-INF:") }
                .filter { index -> lines.getOrNull(index + 1)?.let { it.isNotEmpty() && !it.startsWith('#') } == true }
                .mapNotNull { index -> Regex("(?:[:,])RESOLUTION=\\d+x(\\d+)(?:,|$)").find(lines[index])?.groupValues?.get(1)?.toIntOrNull() }
                .maxOrNull() ?: 0
        }
    }
}

internal class TrailerSourceCache(private val clock: Clock = Clock.systemUTC(), private val capacity: Int = 128) {
    data class Entry(val source: TrailerPlaybackSource?, val validUntilMs: Long)
    private val entries = LinkedHashMap<String, Entry>(16, 0.75f, true)

    @Synchronized fun get(key: String): Entry? {
        val entry = entries[key] ?: return null
        if (clock.millis() >= entry.validUntilMs) { entries.remove(key); return null }
        return entry
    }

    @Synchronized fun put(key: String, source: TrailerPlaybackSource?, ttlMs: Long = 30 * 60_000L) {
        val deadline = minOf(clock.millis() + ttlMs,
            source?.let { TrailerSourceExpiry.expiresAtMs(it) } ?: Long.MAX_VALUE)
        if (deadline <= clock.millis()) return
        entries[key] = Entry(source, deadline)
        while (entries.size > capacity) entries.remove(entries.keys.first())
    }

    @Synchronized fun invalidate(videoUrl: String) {
        entries.entries.removeAll { it.value.source?.videoUrl == videoUrl }
    }

    @Synchronized fun clear() = entries.clear()
}

internal object TrailerSourceExpiry {
    private const val SAFETY_MARGIN_MS = 60_000L
    fun expiresAtMs(source: TrailerPlaybackSource): Long =
        minOf(source.validUntilMs ?: Long.MAX_VALUE,
            listOfNotNull(source.videoUrl, source.audioUrl).mapNotNull(::urlExpiryMs).minOrNull() ?: Long.MAX_VALUE)

    fun isUsable(source: TrailerPlaybackSource, nowMs: Long = System.currentTimeMillis()): Boolean =
        nowMs < expiresAtMs(source)

    private fun urlExpiryMs(url: String): Long? = runCatching {
        val uri = URI(url)
        val query = uri.rawQuery.orEmpty().split('&').mapNotNull {
            val split = it.indexOf('=')
            if (split < 0) null else it.substring(0, split).lowercase() to
                URLDecoder.decode(it.substring(split + 1), "UTF-8")
        }.toMap()
        val epoch = query["expires"]?.toLongOrNull() ?: query["expire"]?.toLongOrNull()
            ?: Regex("/expire/(\\d+)/").find(uri.path.orEmpty())?.groupValues?.get(1)?.toLongOrNull()
            ?: query["policy"]?.let { policy ->
                val decoded = Base64.getDecoder().decode(policy.replace('-', '+').replace('_', '=').replace('~', '/'))
                JsonParser.parseString(String(decoded, Charsets.UTF_8)).asJsonObject
                    .getAsJsonArray("Statement").mapNotNull { statement ->
                        statement.asJsonObject.getAsJsonObject("Condition")
                            ?.getAsJsonObject("DateLessThan")?.get("AWS:EpochTime")?.asLong
                    }.minOrNull()
            }
        epoch?.let { Math.multiplyExact(it, 1000L) - SAFETY_MARGIN_MS }
    }.getOrNull()
}

@Singleton
class ImdbTrailerResolver @Inject constructor(
    private val streamSelector: ImdbStreamSelector,
    private val api: ImdbTrailerApi
) {
    private val sourceCache = TrailerSourceCache()

    suspend fun resolve(imdbId: String): TrailerPlaybackSource? {
        if (!Regex("tt\\d+").matches(imdbId)) return null
        sourceCache.get(imdbId)?.let { return it.source }

        val answer = api.primaryVideo(imdbId)
        if (answer == ImdbTrailerData.Result.Missing) {
            sourceCache.put(imdbId, null, 5 * 60_000L)
            return null
        }
        val video = (answer as? ImdbTrailerData.Result.Found)?.video
            ?.takeIf { it.encodings.isNotEmpty() }
            ?: return null

        val selection = streamSelector.select(video)
        val source = (selection.source ?: selection.lowResolution)
            ?.takeIf { TrailerSourceExpiry.isUsable(it) }
        Log.d(TAG, "IMDb trailer for $imdbId found=${source != null}")
        sourceCache.put(imdbId, source, if (source == null) 5 * 60_000L else 30 * 60_000L)
        return source
    }

    private companion object {
        const val TAG = "ImdbTrailerResolver"
    }
}
