import Foundation

/// Byte-string helpers shared by the media contracts (docs/media-delivery.md conventions).
public enum MediaEncoding {
    private static let alphabet = Array("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_".utf8)
    private static let reverse: [Int8] = {
        var table = [Int8](repeating: -1, count: 256)
        for (index, byte) in alphabet.enumerated() { table[Int(byte)] = Int8(index) }
        return table
    }()

    /// Unpadded base64url (RFC 4648 section 5).
    public static func b64url(_ data: Data) -> String {
        var out = [UInt8]()
        out.reserveCapacity((data.count * 4 + 2) / 3)
        let bytes = [UInt8](data)
        var index = 0
        while index + 3 <= bytes.count {
            let value = UInt32(bytes[index]) << 16 | UInt32(bytes[index + 1]) << 8 | UInt32(bytes[index + 2])
            out.append(alphabet[Int(value >> 18 & 63)])
            out.append(alphabet[Int(value >> 12 & 63)])
            out.append(alphabet[Int(value >> 6 & 63)])
            out.append(alphabet[Int(value & 63)])
            index += 3
        }
        let rest = bytes.count - index
        if rest == 1 {
            let value = UInt32(bytes[index]) << 16
            out.append(alphabet[Int(value >> 18 & 63)])
            out.append(alphabet[Int(value >> 12 & 63)])
        } else if rest == 2 {
            let value = UInt32(bytes[index]) << 16 | UInt32(bytes[index + 1]) << 8
            out.append(alphabet[Int(value >> 18 & 63)])
            out.append(alphabet[Int(value >> 12 & 63)])
            out.append(alphabet[Int(value >> 6 & 63)])
        }
        return String(decoding: out, as: UTF8.self)
    }

    /// Strict unpadded base64url: refuses padding, characters outside the alphabet and non-zero
    /// trailing bits. Returns nil on any of them.
    public static func decodeB64url(_ text: String) -> Data? {
        let chars = Array(text.utf8)
        if chars.count % 4 == 1 { return nil }
        var out = Data()
        out.reserveCapacity(chars.count * 3 / 4)
        var buffer: UInt32 = 0
        var bits = 0
        for char in chars {
            let value = reverse[Int(char)]
            if value < 0 { return nil }
            buffer = buffer << 6 | UInt32(value)
            bits += 6
            if bits >= 8 {
                bits -= 8
                out.append(UInt8(buffer >> UInt32(bits) & 0xff))
            }
        }
        // Leftover bits must be zero (canonical encoding).
        if bits > 0 && buffer & ((1 << UInt32(bits)) - 1) != 0 { return nil }
        return out
    }

    public static func hex(_ data: Data) -> String {
        let digits = Array("0123456789abcdef".utf8)
        var out = [UInt8]()
        out.reserveCapacity(data.count * 2)
        for byte in data {
            out.append(digits[Int(byte >> 4)])
            out.append(digits[Int(byte & 0x0f)])
        }
        return String(decoding: out, as: UTF8.self)
    }

    /// Lowercase or uppercase hex; nil on odd length or a non-hex character.
    public static func fromHex(_ text: String) -> Data? {
        let chars = Array(text.utf8)
        if chars.count % 2 != 0 { return nil }
        var out = Data(capacity: chars.count / 2)
        var index = 0
        while index < chars.count {
            guard let high = nibble(chars[index]), let low = nibble(chars[index + 1]) else { return nil }
            out.append(high << 4 | low)
            index += 2
        }
        return out
    }

    /// Lowercase hex only (the form contracts write).
    public static func isLowerHex(_ text: String, length: Int) -> Bool {
        let chars = Array(text.utf8)
        return chars.count == length && chars.allSatisfy { ($0 >= 0x30 && $0 <= 0x39) || ($0 >= 0x61 && $0 <= 0x66) }
    }

    private static func nibble(_ char: UInt8) -> UInt8? {
        switch char {
        case 0x30...0x39: return char - 0x30
        case 0x61...0x66: return char - 0x61 + 10
        case 0x41...0x46: return char - 0x41 + 10
        default: return nil
        }
    }

    /// Big-endian bytes of value on exactly length bytes.
    static func bigEndian(_ value: UInt64, length: Int) -> Data {
        var out = Data(count: length)
        var rest = value
        for index in stride(from: length - 1, through: 0, by: -1) {
            out[index] = UInt8(rest & 0xff)
            rest >>= 8
        }
        return out
    }

    /// Constant-time comparison of two byte strings of equal length.
    public static func constantTimeEqual(_ left: Data, _ right: Data) -> Bool {
        if left.count != right.count { return false }
        var diff: UInt8 = 0
        for (a, b) in zip(left, right) { diff |= a ^ b }
        return diff == 0
    }
}

/// Patterns of the contracts, written as byte checks (no regex engine needed on the hot path).
enum Pattern {
    static func printable(_ text: String, max: Int = 128) -> Bool {
        let bytes = Array(text.utf8)
        return bytes.count >= 1 && bytes.count <= max && bytes.allSatisfy { $0 >= 0x21 && $0 <= 0x7e }
    }

    static func charset(_ text: String, min: Int, max: Int, extra: Set<UInt8>) -> Bool {
        let bytes = Array(text.utf8)
        guard bytes.count >= min && bytes.count <= max else { return false }
        return bytes.allSatisfy { isAlnum($0) || extra.contains($0) }
    }

    static func isAlnum(_ byte: UInt8) -> Bool {
        (byte >= 0x30 && byte <= 0x39) || (byte >= 0x41 && byte <= 0x5a) || (byte >= 0x61 && byte <= 0x7a)
    }

    static func isLowerAlnum(_ byte: UInt8) -> Bool {
        (byte >= 0x30 && byte <= 0x39) || (byte >= 0x61 && byte <= 0x7a)
    }

    /// `^[A-Za-z0-9_-]{1,64}$`
    static func id(_ text: String) -> Bool { charset(text, min: 1, max: 64, extra: [0x5f, 0x2d]) }

    /// `^[a-z0-9][a-z0-9-]{0,62}$`
    static func nodeId(_ text: String) -> Bool {
        let bytes = Array(text.utf8)
        guard let first = bytes.first, bytes.count <= 63, isLowerAlnum(first) else { return false }
        return bytes.allSatisfy { isLowerAlnum($0) || $0 == 0x2d }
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
