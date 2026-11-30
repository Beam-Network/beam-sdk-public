import Foundation

/// When the next directory re-join of a player may go out (the web player's `RejoinPacing`): at least
/// 2 s between re-joins; failure-driven re-joins back off 2, 4, 8, 16, 30 s (±25 % jitter); a
/// `retry_after_ms` from the directory is a floor (+0–20 %); 30 s of verified media since the last
/// failure-driven re-join forgives the failures. The directory admits a few dozen joins per token
/// nonce per minute (section 8.1).
public final class RejoinPacing: @unchecked Sendable {
    private let lock = NSLock()
    private let minInterval: TimeInterval
    private let base: TimeInterval
    private let maxBackoff: TimeInterval
    private let healthyAfter: TimeInterval
    private var last = Date.distantPast
    private var lastFailure = Date.distantPast
    private var notBefore = Date.distantPast
    public private(set) var failures = 0

    public init(minInterval: TimeInterval = 2, base: TimeInterval = 2, maxBackoff: TimeInterval = 30, healthyAfter: TimeInterval = 30) {
        self.minInterval = minInterval
        self.base = base
        self.maxBackoff = maxBackoff
        self.healthyAfter = healthyAfter
    }

    /// Seconds to wait before the next re-join (`failure`: caused by a failed request, not the expiry).
    public func delay(failure: Bool, now: Date = Date()) -> TimeInterval {
        lock.lock(); defer { lock.unlock() }
        var interval = minInterval
        if failure, failures > 0 {
            let backoff = min(maxBackoff, base * pow(2, Double(failures - 1)))
            interval = max(interval, backoff * Double.random(in: 0.75...1.25))
        }
        return max(0, notBefore.timeIntervalSince(now), last.addingTimeInterval(interval).timeIntervalSince(now))
    }

    /// A re-join goes out now.
    public func started(failure: Bool, now: Date = Date()) {
        lock.lock(); defer { lock.unlock() }
        last = now
        if failure {
            failures += 1
            lastFailure = now
        }
    }

    /// The re-join is over: the spacing counts from here.
    public func finished(now: Date = Date()) {
        lock.lock(); defer { lock.unlock() }
        last = max(last, now)
    }

    /// The directory asked to wait (`retry_after_ms`).
    public func retryAfter(ms: Int?, now: Date = Date()) {
        guard let ms, ms > 0 else { return }
        lock.lock(); defer { lock.unlock() }
        let wait = Double(ms) / 1000
        notBefore = max(notBefore, now.addingTimeInterval(wait + Double.random(in: 0...(wait * 0.2))))
    }

    /// Verified media arrived: after a healthy stretch, failures are forgiven.
    public func healthy(now: Date = Date()) {
        lock.lock(); defer { lock.unlock() }
        if failures > 0, now.timeIntervalSince(lastFailure) >= healthyAfter { failures = 0 }
    }
}
