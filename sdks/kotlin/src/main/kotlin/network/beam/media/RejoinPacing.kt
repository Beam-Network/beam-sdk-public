package network.beam.media

import kotlin.math.pow
import kotlin.random.Random

/**
 * When the next directory re-join of a player may go out (the web player's `RejoinPacing`): at
 * least 2 s between re-joins; failure-driven re-joins back off 2, 4, 8, 16, 30 s (±25 % jitter); a
 * `retry_after_ms` from the directory is a floor (+0–20 %); 30 s of verified media since the last
 * failure-driven re-join forgives the failures. The directory admits a few dozen joins per token
 * nonce per minute (section 8.1).
 */
class RejoinPacing(
    private val minIntervalMs: Long = 2_000,
    private val baseMs: Long = 2_000,
    private val maxMs: Long = 30_000,
    private val healthyAfterMs: Long = 30_000,
    private val now: () -> Long = System::currentTimeMillis,
) {
    private var last = Long.MIN_VALUE / 2
    private var lastFailure = Long.MIN_VALUE / 2
    private var notBefore = 0L

    /** Consecutive failure-driven re-joins not yet forgiven. */
    @get:Synchronized
    var failures = 0
        private set

    /** Milliseconds to wait before the next re-join (`failure`: caused by a failed request, not the expiry). */
    @Synchronized
    fun delayMs(failure: Boolean): Long {
        val at = now()
        var interval = minIntervalMs
        if (failure && failures > 0) {
            val backoff = minOf(maxMs.toDouble(), baseMs * 2.0.pow(failures - 1))
            interval = maxOf(interval, (backoff * Random.nextDouble(0.75, 1.25)).toLong())
        }
        return maxOf(0L, notBefore - at, last + interval - at)
    }

    /** A re-join goes out now. */
    @Synchronized
    fun started(failure: Boolean) {
        last = now()
        if (failure) {
            failures++
            lastFailure = last
        }
    }

    /** The re-join is over: the spacing counts from here. */
    @Synchronized
    fun finished() {
        last = maxOf(last, now())
    }

    /** The directory asked to wait (`retry_after_ms`). */
    @Synchronized
    fun retryAfter(ms: Long?) {
        if (ms == null || ms <= 0) return
        notBefore = maxOf(notBefore, now() + ms + (ms * 0.2 * Random.nextDouble()).toLong())
    }

    /** Verified media arrived: after a healthy stretch, failures are forgiven. */
    @Synchronized
    fun healthy() {
        if (failures > 0 && now() - lastFailure >= healthyAfterMs) failures = 0
    }
}

/**
 * The live manifests a player accepted for one rendition and the sequence floor they set for the
 * next one (docs/media-delivery.md 11.3, S53): without a blocking point, the highest accepted; at
 * `_HLS_msn=m`, the highest accepted from a manifest windowed at a later segment (edges cache one
 * answer per blocking point, so answers for different points are not ordered by sequence); a DVR
 * seek (below the newest accepted window), none.
 */
internal class ManifestFloors {
    private var highest = 0L
    private var newestWindowFirst = 0L
    private val recent = ArrayDeque<Pair<Long, Long>>()

    @Synchronized
    fun floor(msn: Long?): Long {
        if (msn == null) return highest
        if (msn < newestWindowFirst) return 0
        return recent.filter { it.first > msn }.maxOfOrNull { it.second } ?: 0
    }

    @Synchronized
    fun accept(sequence: Long, firstMsn: Long, lastMsn: Long) {
        if (sequence >= highest) {
            highest = sequence
            newestWindowFirst = maxOf(newestWindowFirst, firstMsn)
        }
        recent.addLast(lastMsn to sequence)
        if (recent.size > 8) recent.removeFirst()
    }
}
