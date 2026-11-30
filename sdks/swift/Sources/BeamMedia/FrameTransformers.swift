import BeamMediaCore
import BeamWebRTCCrypto
import Foundation

/// beam-sframe-v1 encryption of one outbound track, called by libwebrtc's frame encryptor for
/// every encoded frame (Opus audio or VP8 video, section 7.4). The sender index and slot come from
/// the session's first key document; the instance is the process start plus the track number.
final class SFrameEncryptTransformer: NSObject, BeamFrameTransformer {
    private let sender: SFrameSender
    private let keyRing: MediaKeyRing
    private let failures = Counter()

    /// Each encryptor takes its own instance from the key ring, so no two encryptors of this sender
    /// pair ever share a KID (and so never a (KID, CTR)).
    init?(source: TrackSource, codec: SFrameCodec, keyRing: MediaKeyRing) {
        guard let pair = keyRing.sender, let instance = keyRing.allocateInstance(source: source) else { return nil }
        sender = SFrameSender(codec: codec, senderIndex: pair.index, senderSlot: pair.slot, instance: instance)
        self.keyRing = keyRing
    }

    var failureCount: Int { failures.value }

    func transformFrame(_ input: UnsafePointer<UInt8>, length: UInt, kind: BeamFrameMediaKind, output: UnsafeMutablePointer<UInt8>,
                        capacity: UInt) -> Int {
        // No key yet (first document pending): drop rather than send in clear.
        guard let key = keyRing.currentSendingKey() else { return -1 }
        do {
            let frame = Data(bytesNoCopy: UnsafeMutableRawPointer(mutating: input), count: Int(length), deallocator: .none)
            let protected = try sender.protect(epoch: key.epoch, baseKey: key.key, frame: frame)
            guard protected.count <= Int(capacity) else { return -1 }
            protected.copyBytes(to: output, count: protected.count)
            return protected.count
        } catch {
            failures.increment()
            return -1
        }
    }
}

/// beam-sframe-v1 decryption of one receive slot. It uses the key ring's receivers (section 7.5
/// "Receiver lifetime"): one bounded receiver per codec for the session key context (256 live KIDs
/// and tombstones), shared by every slot and kept across speaker rotations and reconnects, so a
/// frame received before a reconnect is refused as a replay after it. A frame without
/// a key for its KID is reported recoverable (libwebrtc stashes and retries it); any other failure
/// drops it silently and is counted for the `sframe_decrypt_failed` beacon error (`kid_limit` for
/// `sframe_kid_limit`).
final class SFrameDecryptTransformer: NSObject, BeamFrameTransformer {
    private let audio: SFrameReceiver
    private let video: SFrameReceiver
    private let failures = Counter()
    private let reasons = ReasonCounter()

    init(keyRing: MediaKeyRing) {
        audio = keyRing.receivers.receiver(for: .opus)
        video = keyRing.receivers.receiver(for: .vp8)
        super.init()
    }

    var failureCount: Int { failures.value }

    func transformFrame(_ input: UnsafePointer<UInt8>, length: UInt, kind: BeamFrameMediaKind, output: UnsafeMutablePointer<UInt8>,
                        capacity: UInt) -> Int {
        let receiver = kind == .video ? video : audio
        do {
            let frame = Data(bytesNoCopy: UnsafeMutableRawPointer(mutating: input), count: Int(length), deallocator: .none)
            let result = try receiver.unprotect(frame)
            guard result.frame.count <= Int(capacity) else { return -1 }
            result.frame.copyBytes(to: output, count: result.frame.count)
            return result.frame.count
        } catch let error as SFrameError where error.code == .noKey {
            return -2
        } catch let error as SFrameError {
            failures.increment()
            reasons.add(error.code.rawValue)
            return -1
        } catch {
            failures.increment()
            reasons.add("internal")
            return -1
        }
    }
}

extension SFrameDecryptTransformer {
    /// Frames dropped since the last call, by reason (authentication_failed, replay, …).
    func takeReasons() -> [String: Int] { reasons.take() }
}

final class ReasonCounter: @unchecked Sendable {
    private let lock = NSLock()
    private var counts: [String: Int] = [:]
    func add(_ reason: String) {
        lock.lock()
        counts[reason, default: 0] += 1
        lock.unlock()
    }
    func take() -> [String: Int] {
        lock.lock()
        defer { counts.removeAll(); lock.unlock() }
        return counts
    }
}

final class Counter: @unchecked Sendable {
    private let lock = NSLock()
    private var count = 0
    func increment() {
        lock.lock()
        count += 1
        lock.unlock()
    }
    var value: Int {
        lock.lock()
        defer { lock.unlock() }
        return count
    }
}

extension NSLock {
    /// Runs body under the lock (usable from async code, unlike lock()/unlock()).
    @inline(__always)
    func locked<T>(_ body: () throws -> T) rethrows -> T {
        lock()
        defer { unlock() }
        return try body()
    }
}
