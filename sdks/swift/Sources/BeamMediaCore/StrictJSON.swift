import Foundation

/// A JSON value as the media contracts need it: object members in order with repeats kept, numbers
/// with their value as IEEE double (JavaScript semantics, which the reference implementations
/// share), and strings that remember whether they held a lone surrogate escape.
public indirect enum JSONValue: Equatable {
    case object([(String, JSONValue)])
    case array([JSONValue])
    case string(String, wellFormed: Bool)
    case number(Double)
    case bool(Bool)
    case null

    public static func == (lhs: JSONValue, rhs: JSONValue) -> Bool {
        switch (lhs, rhs) {
        case let (.object(a), .object(b)):
            return a.count == b.count && zip(a, b).allSatisfy { $0.0 == $1.0 && $0.1 == $1.1 }
        case let (.array(a), .array(b)): return a == b
        case let (.string(a, wa), .string(b, wb)): return a == b && wa == wb
        case let (.number(a), .number(b)): return a == b
        case let (.bool(a), .bool(b)): return a == b
        case (.null, .null): return true
        default: return false
        }
    }

    /// Member lookup (the last occurrence, as JavaScript's JSON.parse keeps).
    public subscript(key: String) -> JSONValue? {
        guard case let .object(members) = self else { return nil }
        return members.last(where: { $0.0 == key })?.1
    }

    public var stringValue: String? {
        if case let .string(value, _) = self { return value }
        return nil
    }

    /// A non-negative integer up to 2^53 - 1, whatever its written form (`3`, `3.0`, `3e0`).
    public var safeInteger: Int64? {
        guard case let .number(value) = self, value.isFinite, value.rounded(.towardZero) == value,
              value >= 0, value <= 9_007_199_254_740_991 else { return nil }
        return Int64(value)
    }

    /// Any integer (possibly negative) within ±(2^53 - 1).
    public var integer: Int64? {
        guard case let .number(value) = self, value.isFinite, value.rounded(.towardZero) == value,
              abs(value) <= 9_007_199_254_740_991 else { return nil }
        return Int64(value)
    }

    public var boolValue: Bool? {
        if case let .bool(value) = self { return value }
        return nil
    }

    public var arrayValue: [JSONValue]? {
        if case let .array(value) = self { return value }
        return nil
    }

    public var members: [(String, JSONValue)]? {
        if case let .object(value) = self { return value }
        return nil
    }

    public var isNull: Bool {
        if case .null = self { return true }
        return false
    }
}

public struct JSONParseError: Error, CustomStringConvertible {
    public let offset: Int
    public let reason: String
    public var description: String { "invalid JSON at byte \(offset): \(reason)" }
}

/// RFC 8259 parser, strict as JavaScript's JSON.parse (no trailing commas, no leading zeros,
/// no comments, no control characters in strings).
public enum StrictJSON {
    public static func parse(_ data: Data) throws -> JSONValue {
        var parser = Parser(bytes: [UInt8](data))
        parser.skipWhitespace()
        let value = try parser.value(depth: 0)
        parser.skipWhitespace()
        if parser.index != parser.bytes.count { throw parser.error("trailing data") }
        return value
    }

    public static func parse(_ text: String) throws -> JSONValue {
        try parse(Data(text.utf8))
    }

    /// JSON.stringify of a string: `"`, `\` and control characters escaped, everything else raw.
    public static func quote(_ text: String) -> String {
        var out = "\""
        for scalar in text.unicodeScalars {
            switch scalar {
            case "\"": out += "\\\""
            case "\\": out += "\\\\"
            case "\u{08}": out += "\\b"
            case "\u{0C}": out += "\\f"
            case "\n": out += "\\n"
            case "\r": out += "\\r"
            case "\t": out += "\\t"
            default:
                if scalar.value < 0x20 {
                    out += String(format: "\\u%04x", scalar.value)
                } else {
                    out.unicodeScalars.append(scalar)
                }
            }
        }
        out += "\""
        return out
    }

    private struct Parser {
        let bytes: [UInt8]
        var index = 0

        func error(_ reason: String) -> JSONParseError { JSONParseError(offset: index, reason: reason) }

        mutating func skipWhitespace() {
            while index < bytes.count, [0x20, 0x09, 0x0a, 0x0d].contains(bytes[index]) { index += 1 }
        }

        mutating func value(depth: Int) throws -> JSONValue {
            guard depth < 512 else { throw error("nesting too deep") }
            guard index < bytes.count else { throw error("unexpected end") }
            switch bytes[index] {
            case 0x7b: return try object(depth: depth)
            case 0x5b: return try array(depth: depth)
            case 0x22:
                let (text, wellFormed) = try string()
                return .string(text, wellFormed: wellFormed)
            case 0x74: try literal("true"); return .bool(true)
            case 0x66: try literal("false"); return .bool(false)
            case 0x6e: try literal("null"); return .null
            default: return try number()
            }
        }

        mutating func literal(_ word: String) throws {
            let expected = Array(word.utf8)
            guard index + expected.count <= bytes.count, Array(bytes[index..<index + expected.count]) == expected else {
                throw error("invalid literal")
            }
            index += expected.count
        }

        mutating func object(depth: Int) throws -> JSONValue {
            index += 1
            var members: [(String, JSONValue)] = []
            skipWhitespace()
            if index < bytes.count, bytes[index] == 0x7d { index += 1; return .object(members) }
            while true {
                skipWhitespace()
                guard index < bytes.count, bytes[index] == 0x22 else { throw error("expected a key") }
                let (key, _) = try string()
                skipWhitespace()
                guard index < bytes.count, bytes[index] == 0x3a else { throw error("expected ':'") }
                index += 1
                skipWhitespace()
                members.append((key, try value(depth: depth + 1)))
                skipWhitespace()
                guard index < bytes.count else { throw error("unexpected end") }
                if bytes[index] == 0x2c { index += 1; continue }
                if bytes[index] == 0x7d { index += 1; return .object(members) }
                throw error("expected ',' or '}'")
            }
        }

        mutating func array(depth: Int) throws -> JSONValue {
            index += 1
            var items: [JSONValue] = []
            skipWhitespace()
            if index < bytes.count, bytes[index] == 0x5d { index += 1; return .array(items) }
            while true {
                skipWhitespace()
                items.append(try value(depth: depth + 1))
                skipWhitespace()
                guard index < bytes.count else { throw error("unexpected end") }
                if bytes[index] == 0x2c { index += 1; continue }
                if bytes[index] == 0x5d { index += 1; return .array(items) }
                throw error("expected ',' or ']'")
            }
        }

        /// Returns the decoded string (lone surrogates become U+FFFD) and whether it was well formed.
        mutating func string() throws -> (String, Bool) {
            index += 1
            var units: [UInt16] = []
            var wellFormed = true
            var raw: [UInt8] = []
            func flushRaw() throws {
                if raw.isEmpty { return }
                guard let text = String(data: Data(raw), encoding: .utf8) else {
                    throw JSONParseError(offset: index, reason: "invalid UTF-8")
                }
                units.append(contentsOf: text.utf16)
                raw.removeAll(keepingCapacity: true)
            }
            while true {
                guard index < bytes.count else { throw error("unterminated string") }
                let byte = bytes[index]
                if byte == 0x22 { index += 1; break }
                if byte < 0x20 { throw error("control character in string") }
                if byte != 0x5c { raw.append(byte); index += 1; continue }
                try flushRaw()
                index += 1
                guard index < bytes.count else { throw error("unterminated escape") }
                let escape = bytes[index]
                index += 1
                switch escape {
                case 0x22: units.append(0x22)
                case 0x5c: units.append(0x5c)
                case 0x2f: units.append(0x2f)
                case 0x62: units.append(0x08)
                case 0x66: units.append(0x0c)
                case 0x6e: units.append(0x0a)
                case 0x72: units.append(0x0d)
                case 0x74: units.append(0x09)
                case 0x75:
                    guard index + 4 <= bytes.count,
                          let hex = String(bytes: bytes[index..<index + 4], encoding: .ascii),
                          hex.utf8.allSatisfy({ ($0 >= 0x30 && $0 <= 0x39) || ($0 | 0x20 >= 0x61 && $0 | 0x20 <= 0x66) }),
                          let unit = UInt16(hex, radix: 16) else { throw error("invalid \\u escape") }
                    units.append(unit)
                    index += 4
                default: throw error("invalid escape")
                }
            }
            try flushRaw()
            // Replace lone surrogates with U+FFFD (as Go's decoder and the TS reference compare keys).
            var scalars = String.UnicodeScalarView()
            var position = 0
            while position < units.count {
                let unit = units[position]
                if unit >= 0xD800 && unit <= 0xDBFF, position + 1 < units.count,
                   units[position + 1] >= 0xDC00 && units[position + 1] <= 0xDFFF {
                    let value = 0x10000 + ((UInt32(unit) - 0xD800) << 10) + (UInt32(units[position + 1]) - 0xDC00)
                    scalars.append(Unicode.Scalar(value)!)
                    position += 2
                    continue
                }
                if unit >= 0xD800 && unit <= 0xDFFF {
                    wellFormed = false
                    scalars.append("\u{FFFD}")
                } else {
                    scalars.append(Unicode.Scalar(unit)!)
                }
                position += 1
            }
            return (String(scalars), wellFormed)
        }

        mutating func number() throws -> JSONValue {
            let start = index
            if index < bytes.count, bytes[index] == 0x2d { index += 1 }
            guard index < bytes.count, bytes[index] >= 0x30, bytes[index] <= 0x39 else { throw error("invalid number") }
            if bytes[index] == 0x30 {
                index += 1
            } else {
                while index < bytes.count, bytes[index] >= 0x30, bytes[index] <= 0x39 { index += 1 }
            }
            if index < bytes.count, bytes[index] == 0x2e {
                index += 1
                let digits = index
                while index < bytes.count, bytes[index] >= 0x30, bytes[index] <= 0x39 { index += 1 }
                if index == digits { throw error("invalid fraction") }
            }
            if index < bytes.count, bytes[index] == 0x65 || bytes[index] == 0x45 {
                index += 1
                if index < bytes.count, bytes[index] == 0x2b || bytes[index] == 0x2d { index += 1 }
                let digits = index
                while index < bytes.count, bytes[index] >= 0x30, bytes[index] <= 0x39 { index += 1 }
                if index == digits { throw error("invalid exponent") }
            }
            let text = String(decoding: bytes[start..<index], as: UTF8.self)
            guard let value = Double(text) else { throw error("invalid number") }
            return .number(value)
        }
    }
}
