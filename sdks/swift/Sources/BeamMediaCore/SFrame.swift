import CryptoKit
import Foundation

/// beam-sframe-v1 (docs/media-delivery.md section 7): RFC 9605 SFrame, cipher suite
/// AES_128_GCM_SHA256_128 (0x0004), KID = sender slot (16) | instance (24) | sender index (16) |
/// epoch low 8 bits, and a codec clear prefix authenticated as SFrame metadata.
public enum SFrame {
    public static let scheme = "beam-sframe-v1"
    public static let cipherSuite: UInt16 = 0x0004
    public static let keyBytes = 16
    public static let nonceBytes = 12
    public static let tagBytes = 16
    /// Counters tracked below the highest seen, per KID (section 7.5).
    public static let replayWindow: UInt64 = 1024
    public static let mlsExporterLabel = "SFrame 1.0 Base Key"
    public static let customerKeySalt = "beam-sframe-v1 customer key"
    /// A sender switches to a new epoch this long after installing it.
    public static let senderSwitchDelayMs = 1_000
    /// A receiver keeps the previous epoch's key this long after a new one is installed.
    public static let previousEpochGraceMs = 5_000
    /// Largest header: config byte, 8-byte KID, 8-byte CTR.
    public static let maxHeaderBytes = 17
    /// Largest per-frame expansion: header and tag.
    public static let maxOverhead = maxHeaderBytes + tagBytes
}

public enum SFrameCodec: String, Sendable {
    case opus, vp8
}

public enum SFrameErrorCode: String, Sendable {
    case authenticationFailed = "authentication_failed"
    case noKey = "no_key"
    case headerInvalid = "header_invalid"
    case frameInvalid = "frame_invalid"
    case replay
    case counterExhausted = "counter_exhausted"
    /// The receiver's live KIDs and tombstones are full (section 7.5); counted as `sframe_kid_limit`.
    case kidLimit = "kid_limit"
}

public struct SFrameError: Error, Equatable, CustomStringConvertible {
    public let code: SFrameErrorCode
    public init(_ code: SFrameErrorCode) { self.code = code }
    public var description: String { "sframe: \(code.rawValue)" }
}

public struct SFrameHeader: Equatable {
    public let kid: UInt64
    public let ctr: UInt64
    public let length: Int
}

public struct SFrameKidParts: Equatable {
    public let senderSlot: UInt16
    public let instance: UInt32
    public let senderIndex: UInt16
    public let epochBits: UInt8
}

extension SFrame {
    private static func minimalBigEndian(_ value: UInt64) -> Data {
        var bytes: [UInt8] = []
        var rest = value
        repeat {
            bytes.insert(UInt8(rest & 0xff), at: 0)
            rest >>= 8
        } while rest > 0
        return Data(bytes)
    }

    /// RFC 9605 section 4.3 header with minimal field lengths.
    public static func encodeHeader(kid: UInt64, ctr: UInt64) -> Data {
        var config: UInt8 = 0
        var kidBytes = Data()
        var ctrBytes = Data()
        if kid < 8 {
            config |= UInt8(kid) << 4
        } else {
            kidBytes = minimalBigEndian(kid)
            config |= 0x80 | UInt8(kidBytes.count - 1) << 4
        }
        if ctr < 8 {
            config |= UInt8(ctr)
        } else {
            ctrBytes = minimalBigEndian(ctr)
            config |= 0x08 | UInt8(ctrBytes.count - 1)
        }
        return Data([config]) + kidBytes + ctrBytes
    }

    /// Parses the header at the start of data; extended fields must be minimal.
    public static func decodeHeader<D: DataProtocol>(_ data: D) throws -> SFrameHeader where D.Index == Int {
        let bytes = Array(data)
        guard let config = bytes.first else { throw SFrameError(.headerInvalid) }
        var offset = 1
        func field(extended: Bool, value: UInt8) throws -> UInt64 {
            if !extended { return UInt64(value) }
            let size = Int(value) + 1
            guard bytes.count >= offset + size else { throw SFrameError(.headerInvalid) }
            var result: UInt64 = 0
            for byte in bytes[offset..<offset + size] { result = result << 8 | UInt64(byte) }
            if result < 8 || minimalBigEndian(result).count != size { throw SFrameError(.headerInvalid) }
            offset += size
            return result
        }
        let kid = try field(extended: config & 0x80 != 0, value: config >> 4 & 0x07)
        let ctr = try field(extended: config & 0x08 != 0, value: config & 0x07)
        return SFrameHeader(kid: kid, ctr: ctr, length: offset)
    }

    /// RFC 9605 section 4.4.2 for cipher suite 0x0004.
    public static func deriveKeySalt(kid: UInt64, baseKey: Data) -> (key: Data, salt: Data) {
        let secret = HKDF<SHA256>.extract(inputKeyMaterial: SymmetricKey(data: baseKey), salt: Data())
        let suffix = MediaEncoding.bigEndian(kid, length: 8) + MediaEncoding.bigEndian(UInt64(cipherSuite), length: 2)
        let key = HKDF<SHA256>.expand(pseudoRandomKey: secret, info: Data("SFrame 1.0 Secret key ".utf8) + suffix, outputByteCount: keyBytes)
        let salt = HKDF<SHA256>.expand(pseudoRandomKey: secret, info: Data("SFrame 1.0 Secret salt ".utf8) + suffix, outputByteCount: nonceBytes)
        return (key.withUnsafeBytes { Data($0) }, salt.withUnsafeBytes { Data($0) })
    }

    static func nonce(salt: Data, ctr: UInt64) -> Data {
        var out = MediaEncoding.bigEndian(ctr, length: nonceBytes)
        for index in 0..<nonceBytes { out[index] ^= salt[salt.startIndex + index] }
        return out
    }

    static func seal(key: Data, salt: Data, ctr: UInt64, aad: Data, plaintext: Data) throws -> Data {
        let box = try AES.GCM.seal(plaintext, using: SymmetricKey(data: key), nonce: AES.GCM.Nonce(data: nonce(salt: salt, ctr: ctr)),
                                   authenticating: aad)
        return box.ciphertext + box.tag
    }

    static func open(key: Data, salt: Data, ctr: UInt64, aad: Data, body: Data) throws -> Data {
        guard body.count >= tagBytes else { throw SFrameError(.authenticationFailed) }
        do {
            let box = try AES.GCM.SealedBox(nonce: AES.GCM.Nonce(data: nonce(salt: salt, ctr: ctr)),
                                            ciphertext: body.prefix(body.count - tagBytes), tag: body.suffix(tagBytes))
            return try AES.GCM.open(box, using: SymmetricKey(data: key), authenticating: aad)
        } catch {
            throw SFrameError(.authenticationFailed)
        }
    }

    /// RFC 9605 section 4.4.3: header || ciphertext || tag.
    public static func encrypt(baseKey: Data, kid: UInt64, ctr: UInt64, metadata: Data, plaintext: Data) throws -> Data {
        guard baseKey.count == keyBytes else { throw SFrameError(.noKey) }
        let (key, salt) = deriveKeySalt(kid: kid, baseKey: baseKey)
        let header = encodeHeader(kid: kid, ctr: ctr)
        return header + (try seal(key: key, salt: salt, ctr: ctr, aad: header + metadata, plaintext: plaintext))
    }

    /// RFC 9605 section 4.4.4; `keyFor` returns the base key of a KID, or nil.
    public static func decrypt(keyFor: (UInt64) -> Data?, metadata: Data, ciphertext: Data) throws -> (plaintext: Data, kid: UInt64, ctr: UInt64) {
        let data = Data(ciphertext)
        let header = try decodeHeader(data)
        guard let baseKey = keyFor(header.kid), baseKey.count == keyBytes else { throw SFrameError(.noKey) }
        guard data.count - header.length >= tagBytes else { throw SFrameError(.authenticationFailed) }
        let (key, salt) = deriveKeySalt(kid: header.kid, baseKey: baseKey)
        let plaintext = try open(key: key, salt: salt, ctr: header.ctr, aad: data.prefix(header.length) + metadata,
                                 body: data.dropFirst(header.length))
        return (plaintext, header.kid, header.ctr)
    }

    /// Composes a KID: sender slot (16) | instance (24) | sender index (16) | epoch low 8 bits.
    public static func kid(senderSlot: UInt16, instance: UInt32, senderIndex: UInt16, epoch: UInt64) -> UInt64 {
        precondition(instance <= 0xffffff, "sframe: instance is 24-bit")
        return UInt64(senderSlot) << 48 | UInt64(instance) << 24 | UInt64(senderIndex) << 8 | (epoch & 0xff)
    }

    public static func splitKid(_ kid: UInt64) -> SFrameKidParts {
        SFrameKidParts(senderSlot: UInt16(kid >> 48 & 0xffff), instance: UInt32(kid >> 24 & 0xffffff),
                       senderIndex: UInt16(kid >> 8 & 0xffff), epochBits: UInt8(kid & 0xff))
    }

    /// A random 24-bit instance start, drawn once per process (section 7.3).
    public static let processInstanceStart: UInt32 = UInt32.random(in: 0...0xffffff)

    /// The instance of an encryptor: the process start plus the track number, modulo 2^24.
    public static func instance(forTrack number: UInt32) -> UInt32 {
        (processInstanceStart &+ number) & 0xffffff
    }

    private static func mlsVarint(_ length: Int) -> Data {
        if length < 1 << 6 { return Data([UInt8(length)]) }
        if length < 1 << 14 { return Data([0x40 | UInt8(length >> 8), UInt8(length & 0xff)]) }
        return Data([0x80 | UInt8(length >> 24 & 0x3f), UInt8(length >> 16 & 0xff), UInt8(length >> 8 & 0xff), UInt8(length & 0xff)])
    }

    private static func mlsExpandWithLabel(secret: Data, label: Data, context: Data, length: Int) -> Data {
        let fullLabel = Data("MLS 1.0 ".utf8) + label
        let info = Data([UInt8(length >> 8), UInt8(length & 0xff)]) + mlsVarint(fullLabel.count) + fullLabel + mlsVarint(context.count) + context
        return HKDF<SHA256>.expand(pseudoRandomKey: secret, info: info, outputByteCount: length).withUnsafeBytes { Data($0) }
    }

    /// RFC 9420 section 8.5 MLS-Exporter for SHA-256 MLS cipher suites.
    public static func mlsExporter(exporterSecret: Data, label: Data, context: Data, length: Int) -> Data {
        precondition(length >= 1 && length <= 255 * 32, "mls exporter: length out of range")
        let derived = mlsExpandWithLabel(secret: exporterSecret, label: label, context: Data(), length: 32)
        return mlsExpandWithLabel(secret: derived, label: Data("exported".utf8), context: Data(SHA256.hash(data: context)), length: length)
    }

    /// The base key of an MLS epoch: MLS-Exporter("SFrame 1.0 Base Key", "", 16).
    public static func baseKeyFromMls(exporterSecret: Data) -> Data {
        mlsExporter(exporterSecret: exporterSecret, label: Data(mlsExporterLabel.utf8), context: Data(), length: keyBytes)
    }

    /// Recommended customer-backend base key of a session epoch (section 7.6).
    public static func customerBaseKey(masterSecret: Data, sessionId: String, epoch: UInt64) -> Data {
        let prk = HKDF<SHA256>.extract(inputKeyMaterial: SymmetricKey(data: masterSecret), salt: Data(customerKeySalt.utf8))
        let info = Data(sessionId.utf8) + Data([0]) + MediaEncoding.bigEndian(epoch, length: 8)
        return HKDF<SHA256>.expand(pseudoRandomKey: prk, info: info, outputByteCount: keyBytes).withUnsafeBytes { Data($0) }
    }

    /// Leading bytes of an encoded frame left in clear (section 7.4).
    public static func clearPrefixLength(codec: SFrameCodec, frame: Data) throws -> Int {
        guard let first = frame.first else { throw SFrameError(.frameInvalid) }
        switch codec {
        case .opus: return 0
        case .vp8:
            let prefix = first & 0x01 == 0 ? 10 : 3
            if frame.count < prefix { throw SFrameError(.frameInvalid) }
            return prefix
        }
    }

    /// Encrypts one encoded frame: clear prefix || SFrame header || ciphertext || tag.
    public static func protectFrame(codec: SFrameCodec, baseKey: Data, kid: UInt64, ctr: UInt64, frame: Data) throws -> Data {
        let frame = Data(frame)
        let prefix = try clearPrefixLength(codec: codec, frame: frame)
        let clear = frame.prefix(prefix)
        return clear + (try encrypt(baseKey: baseKey, kid: kid, ctr: ctr, metadata: clear, plaintext: frame.dropFirst(prefix)))
    }

    /// Reverses protectFrame.
    public static func unprotectFrame(codec: SFrameCodec, keyFor: (UInt64) -> Data?, protectedFrame: Data) throws -> (frame: Data, kid: UInt64, ctr: UInt64) {
        let data = Data(protectedFrame)
        let prefix = try clearPrefixLength(codec: codec, frame: data)
        let clear = data.prefix(prefix)
        let result = try decrypt(keyFor: keyFor, metadata: clear, ciphertext: data.dropFirst(prefix))
        return (clear + result.plaintext, result.kid, result.ctr)
    }
}

/// Derived key and salt per KID, refreshed when the epoch's base key changes. Bounded, so forged
/// KIDs cannot grow it without limit.
struct SFrameKeyCache {
    private var entries: [UInt64: (baseKey: Data, key: Data, salt: Data)] = [:]
    private let capacity = 512

    mutating func get(kid: UInt64, baseKey: Data) -> (key: Data, salt: Data) {
        if let cached = entries[kid], cached.baseKey == baseKey { return (cached.key, cached.salt) }
        if entries.count >= capacity { entries.removeAll(keepingCapacity: true) }
        let derived = SFrame.deriveKeySalt(kid: kid, baseKey: baseKey)
        entries[kid] = (Data(baseKey), derived.key, derived.salt)
        return derived
    }
}

/// One encryptor instance (one outbound track): the key provider's sender index and slot, a
/// 24-bit instance and a counter per KID. Safe for concurrent use: the counter is reserved under
/// a lock before encrypting, so concurrent calls never share a counter and a counter is never
/// reused (a refused frame still consumes its counter).
public final class SFrameSender: @unchecked Sendable {
    public let codec: SFrameCodec
    public let senderIndex: UInt16
    public let senderSlot: UInt16
    public let instance: UInt32
    private let lock = NSLock()
    private var counters: [UInt64: UInt64] = [:]
    private var exhausted: Set<UInt64> = []
    private var keys = SFrameKeyCache()

    public init(codec: SFrameCodec, senderIndex: UInt16, senderSlot: UInt16, instance: UInt32) {
        precondition(instance <= 0xffffff, "sframe: instance is 24-bit")
        self.codec = codec
        self.senderIndex = senderIndex
        self.senderSlot = senderSlot
        self.instance = instance
    }

    public func kid(epoch: UInt64) -> UInt64 {
        SFrame.kid(senderSlot: senderSlot, instance: instance, senderIndex: senderIndex, epoch: epoch)
    }

    public func protect(epoch: UInt64, baseKey: Data, frame: Data) throws -> Data {
        guard baseKey.count == SFrame.keyBytes else { throw SFrameError(.noKey) }
        let frame = Data(frame)
        let prefix = try SFrame.clearPrefixLength(codec: codec, frame: frame)
        let kid = kid(epoch: epoch)
        lock.lock()
        if exhausted.contains(kid) {
            lock.unlock()
            throw SFrameError(.counterExhausted)
        }
        let ctr = counters[kid] ?? 0
        if ctr == UInt64.max { exhausted.insert(kid) } else { counters[kid] = ctr + 1 }
        let (key, salt) = keys.get(kid: kid, baseKey: baseKey)
        lock.unlock()
        let clear = frame.prefix(prefix)
        let header = SFrame.encodeHeader(kid: kid, ctr: ctr)
        return clear + header + (try SFrame.seal(key: key, salt: salt, ctr: ctr, aad: header + clear, plaintext: frame.dropFirst(prefix)))
    }
}

/// Per-KID replay window (RFC 9605 section 7.4): the highest counter seen and the counters seen
/// within the 1,024 below it. A window revived from a tombstone refuses every counter at or below
/// its `floor`.
struct SFrameReplayWindow {
    private var highest: UInt64?
    private var seen: Set<UInt64> = []
    let floor: UInt64?

    init(floor: UInt64? = nil) { self.floor = floor }

    /// The highest authenticated counter (or the floor): what a tombstone keeps.
    var top: UInt64? {
        guard let highest else { return floor }
        guard let floor else { return highest }
        return max(highest, floor)
    }

    mutating func accept(_ ctr: UInt64) -> Bool {
        if let floor, ctr <= floor { return false }
        if let highest {
            if highest >= SFrame.replayWindow && ctr <= highest - SFrame.replayWindow { return false }
            if seen.contains(ctr) { return false }
        }
        seen.insert(ctr)
        if highest == nil || ctr > highest! {
            highest = ctr
            if ctr >= SFrame.replayWindow {
                let floor = ctr - SFrame.replayWindow
                seen = seen.filter { $0 > floor }
            }
        }
        return true
    }
}

/// Decrypts the frames of one inbound track or receive slot (rotating speakers included): base
/// keys by epoch (one per low 8 bits), and per KID a derived key and a replay window (section
/// 7.5). Thread-safe.
///
/// - Per-KID state is created only after a frame of that KID authenticates: forged frames with
///   arbitrary KIDs cost CPU, never memory.
/// - At most `maxKids` live KIDs (256): beyond, the least recently used one is evicted into a
///   tombstone (KID -> highest authenticated CTR), so when it returns only counters above it are
///   accepted. A new KID is refused (`kid_limit`) only when `maxTombstones` (4,096) are held.
/// - Removing or replacing an epoch drops its KIDs and tombstones, and the receiver never installs
///   that epoch again (the last 64 removed epochs are remembered, older ones fall below a floor).
///   A new session uses a new receiver; a reconnect within the session keeps it (one receiver per
///   session key context and codec: `SFrameSessionReceivers`).
public final class SFrameReceiver: @unchecked Sendable {
    /// Live KIDs with state per receiver (section 7.5).
    public static let maxKidsDefault = 256
    /// Tombstones of evicted KIDs per receiver.
    public static let maxTombstonesDefault = 4_096
    /// Removed or replaced epochs a receiver remembers (older ones fall below its floor).
    public static let removedEpochsKept = 64

    private struct KidState {
        var baseKey: Data
        var key: Data
        var salt: Data
        var window: SFrameReplayWindow
        var lastUsed: UInt64
    }

    public let codec: SFrameCodec
    public let maxKids: Int
    public let maxTombstones: Int
    private let lock = NSLock()
    private var epochs: [UInt8: (epoch: UInt64, baseKey: Data)] = [:]
    private var kids: [UInt64: KidState] = [:]
    private var tombstones: [UInt64: UInt64] = [:]
    private var removed: [UInt64] = []
    private var removedFloor: UInt64?
    private var clock: UInt64 = 0

    /// Bounds that are not positive fall back to the contract's (vectors lower them to test the rules).
    public init(codec: SFrameCodec, maxKids: Int = SFrameReceiver.maxKidsDefault, maxTombstones: Int = SFrameReceiver.maxTombstonesDefault) {
        self.codec = codec
        self.maxKids = maxKids > 0 ? maxKids : SFrameReceiver.maxKidsDefault
        self.maxTombstones = maxTombstones > 0 ? maxTombstones : SFrameReceiver.maxTombstonesDefault
    }

    /// Live KIDs with state (for tests and metrics).
    public var kidCount: Int {
        lock.lock()
        defer { lock.unlock() }
        return kids.count
    }

    /// Tombstones of evicted KIDs (for tests and metrics).
    public var tombstoneCount: Int {
        lock.lock()
        defer { lock.unlock() }
        return tombstones.count
    }

    /// Installs an epoch's key. Installing the epoch already held (same epoch, same key) changes
    /// nothing; an older epoch with the same low 8 bits is replaced (and remembered as removed). An
    /// epoch this receiver removed or replaced, or older than the one it holds for those low bits,
    /// is ignored.
    public func setEpoch(_ epoch: UInt64, baseKey: Data) {
        let bits = UInt8(epoch & 0xff)
        lock.lock()
        defer { lock.unlock() }
        if wasRemoved(epoch) { return }
        let current = epochs[bits]
        if let current, current.epoch > epoch { return }
        if let current, current.epoch == epoch, current.baseKey == baseKey { return }
        epochs[bits] = (epoch, Data(baseKey))
        if let current, current.epoch != epoch {
            markRemoved(current.epoch)
            dropKids(bits)
        }
    }

    /// Drops an epoch's key and its KIDs' state (after the previous-epoch grace); it is never
    /// installed again.
    public func removeEpoch(_ epoch: UInt64) {
        let bits = UInt8(epoch & 0xff)
        lock.lock()
        defer { lock.unlock() }
        guard epochs[bits]?.epoch == epoch else { return }
        epochs.removeValue(forKey: bits)
        dropKids(bits)
        markRemoved(epoch)
    }

    public var installedEpochs: [UInt64] {
        lock.lock()
        defer { lock.unlock() }
        return epochs.values.map(\.epoch).sorted()
    }

    private func wasRemoved(_ epoch: UInt64) -> Bool {
        if let removedFloor, epoch <= removedFloor { return true }
        return removed.contains(epoch)
    }

    private func markRemoved(_ epoch: UInt64) {
        if removed.contains(epoch) { return }
        removed.append(epoch)
        if removed.count > SFrameReceiver.removedEpochsKept {
            let oldest = removed.removeFirst()
            if removedFloor == nil || oldest > removedFloor! { removedFloor = oldest }
        }
    }

    private func dropKids(_ bits: UInt8) {
        for kid in kids.keys where UInt8(kid & 0xff) == bits { kids.removeValue(forKey: kid) }
        for kid in tombstones.keys where UInt8(kid & 0xff) == bits { tombstones.removeValue(forKey: kid) }
    }

    public func unprotect(_ protectedFrame: Data) throws -> (frame: Data, kid: UInt64, ctr: UInt64) {
        let data = Data(protectedFrame)
        let prefix = try SFrame.clearPrefixLength(codec: codec, frame: data)
        let rest = data.dropFirst(prefix)
        let header = try SFrame.decodeHeader(Data(rest))
        lock.lock()
        defer { lock.unlock() }
        guard let epoch = epochs[UInt8(header.kid & 0xff)] else { throw SFrameError(.noKey) }
        let body = rest.dropFirst(header.length)
        guard body.count >= SFrame.tagBytes else { throw SFrameError(.authenticationFailed) }
        // A new KID's key is derived without being kept until its frame authenticates.
        let known = kids[header.kid]
        let (key, salt): (Data, Data)
        if let known, known.baseKey == epoch.baseKey {
            (key, salt) = (known.key, known.salt)
        } else {
            (key, salt) = SFrame.deriveKeySalt(kid: header.kid, baseKey: epoch.baseKey)
        }
        let clear = data.prefix(prefix)
        let plaintext = try SFrame.open(key: key, salt: salt, ctr: header.ctr, aad: Data(rest.prefix(header.length)) + clear, body: Data(body))
        var state: KidState
        if let known {
            state = known
            state.baseKey = epoch.baseKey
            state.key = key
            state.salt = salt
        } else {
            let tombstone = tombstones[header.kid]
            if let tombstone, header.ctr <= tombstone { throw SFrameError(.replay) }
            if kids.count >= maxKids {
                let held = tombstones.count - (tombstone == nil ? 0 : 1)
                if held >= maxTombstones { throw SFrameError(.kidLimit) }
                if let (lruKid, lru) = kids.min(by: { $0.value.lastUsed < $1.value.lastUsed }) {
                    kids.removeValue(forKey: lruKid)
                    if let top = lru.window.top { tombstones[lruKid] = top }
                }
            }
            tombstones.removeValue(forKey: header.kid)
            state = KidState(baseKey: epoch.baseKey, key: key, salt: salt, window: SFrameReplayWindow(floor: tombstone), lastUsed: 0)
        }
        let accepted = state.window.accept(header.ctr)
        if accepted {
            // Most recently used last.
            clock += 1
            state.lastUsed = clock
        }
        kids[header.kid] = state
        if !accepted { throw SFrameError(.replay) }
        return (clear + plaintext, header.kid, header.ctr)
    }
}

/// The SFrame receive state of one session key context (section 7.5 "Receiver lifetime", S40): one
/// bounded receiver per codec, shared by every receive slot and connection of the session and kept
/// across reconnects. Mirrors the reference `SFrameSessionReceivers` of the media contracts.
///
/// Receiver state belongs to the session's key context, not to a connection: a receiver made per
/// connection would start with empty replay windows after a reconnect that an untrusted SFU can
/// force, and accept again every frame of the current epoch. Create it when the session's key
/// context starts, install and remove epochs through it, and hand `receiver(for:)` to every receive
/// slot of every connection of that session, the ones opened after a reconnect included.
/// Reinstalling the held epochs after a reconnect changes nothing, and an epoch removed before it
/// stays removed. A new session or key context uses a new instance. Thread-safe.
public final class SFrameSessionReceivers: @unchecked Sendable {
    public let sessionId: String
    private let opus: SFrameReceiver
    private let vp8: SFrameReceiver

    public init(sessionId: String, maxKids: Int = SFrameReceiver.maxKidsDefault,
                maxTombstones: Int = SFrameReceiver.maxTombstonesDefault) {
        self.sessionId = sessionId
        opus = SFrameReceiver(codec: .opus, maxKids: maxKids, maxTombstones: maxTombstones)
        vp8 = SFrameReceiver(codec: .vp8, maxKids: maxKids, maxTombstones: maxTombstones)
    }

    /// The receiver every slot of this session uses for `codec` (the same object on every call).
    public func receiver(for codec: SFrameCodec) -> SFrameReceiver {
        switch codec {
        case .opus: return opus
        case .vp8: return vp8
        }
    }

    /// Installs an epoch's key in every codec's receiver (`SFrameReceiver.setEpoch`).
    public func setEpoch(_ epoch: UInt64, baseKey: Data) {
        opus.setEpoch(epoch, baseKey: baseKey)
        vp8.setEpoch(epoch, baseKey: baseKey)
    }

    /// Removes an epoch from every codec's receiver; it is never installed again in this session.
    public func removeEpoch(_ epoch: UInt64) {
        opus.removeEpoch(epoch)
        vp8.removeEpoch(epoch)
    }

    /// Decrypts one frame of `codec` with the session's receiver for it.
    public func unprotect(codec: SFrameCodec, _ protectedFrame: Data) throws -> (frame: Data, kid: UInt64, ctr: UInt64) {
        try receiver(for: codec).unprotect(protectedFrame)
    }
}
