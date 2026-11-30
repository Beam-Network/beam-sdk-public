package network.beam.media.contracts

/**
 * A JSON value as the media contracts need it: object members in order with repeats kept, numbers
 * as IEEE doubles (JavaScript semantics, shared by the reference implementations), and strings
 * that remember whether they held a lone surrogate escape.
 */
sealed class JsonValue {
    data class Obj(override val members: List<Pair<String, JsonValue>>) : JsonValue()
    data class Arr(val items: List<JsonValue>) : JsonValue()
    data class Str(val value: String, val wellFormed: Boolean) : JsonValue()
    data class Num(val value: Double) : JsonValue()
    data class Bool(val value: Boolean) : JsonValue()
    object Null : JsonValue()

    /** Member lookup (the last occurrence, as JavaScript's JSON.parse keeps). */
    operator fun get(key: String): JsonValue? = members?.lastOrNull { it.first == key }?.second

    val string: String? get() = (this as? Str)?.value
    val bool: Boolean? get() = (this as? Bool)?.value
    val array: List<JsonValue>? get() = (this as? Arr)?.items
    open val members: List<Pair<String, JsonValue>>? get() = null
    val isNull: Boolean get() = this === Null

    /** A non-negative integer up to 2^53 - 1, whatever its written form (`3`, `3.0`, `3e0`). */
    val safeInteger: Long?
        get() {
            val value = (this as? Num)?.value ?: return null
            if (!value.isFinite() || value != Math.floor(value) || value < 0 || value > MAX_SAFE) return null
            return value.toLong()
        }

    /** Any integer within ±(2^53 - 1). */
    val integer: Long?
        get() {
            val value = (this as? Num)?.value ?: return null
            if (!value.isFinite() || value != Math.floor(value) || Math.abs(value) > MAX_SAFE) return null
            return value.toLong()
        }

    companion object {
        const val MAX_SAFE = 9_007_199_254_740_991.0
    }
}

class JsonParseException(message: String) : Exception(message)

/** RFC 8259 parser, strict as JavaScript's JSON.parse. */
object StrictJson {
    fun parse(data: ByteArray): JsonValue {
        val decoder = Charsets.UTF_8.newDecoder()
            .onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
            .onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT)
        val text = try {
            decoder.decode(java.nio.ByteBuffer.wrap(data)).toString()
        } catch (error: java.nio.charset.CharacterCodingException) {
            throw JsonParseException("invalid UTF-8")
        }
        return parse(text)
    }

    fun parse(text: String): JsonValue {
        val parser = Parser(text)
        parser.skipWhitespace()
        val value = parser.value(0)
        parser.skipWhitespace()
        if (parser.index != text.length) throw JsonParseException("trailing data at ${parser.index}")
        return value
    }

    /** JSON.stringify of a string: `"`, `\` and control characters escaped, the rest raw. */
    fun quote(text: String): String {
        val out = StringBuilder(text.length + 2).append('"')
        for (char in text) {
            when {
                char == '"' -> out.append("\\\"")
                char == '\\' -> out.append("\\\\")
                char == '\b' -> out.append("\\b")
                char == '\u000c' -> out.append("\\f")
                char == '\n' -> out.append("\\n")
                char == '\r' -> out.append("\\r")
                char == '\t' -> out.append("\\t")
                char.code < 0x20 -> out.append(String.format("\\u%04x", char.code))
                else -> out.append(char)
            }
        }
        return out.append('"').toString()
    }

    private class Parser(val text: String) {
        var index = 0

        fun fail(reason: String): Nothing = throw JsonParseException("$reason at $index")

        fun skipWhitespace() {
            while (index < text.length && text[index] in " \t\n\r") index++
        }

        fun value(depth: Int): JsonValue {
            if (depth >= 512) fail("nesting too deep")
            if (index >= text.length) fail("unexpected end")
            return when (text[index]) {
                '{' -> obj(depth)
                '[' -> arr(depth)
                '"' -> str()
                't' -> literal("true", JsonValue.Bool(true))
                'f' -> literal("false", JsonValue.Bool(false))
                'n' -> literal("null", JsonValue.Null)
                else -> number()
            }
        }

        fun literal(word: String, value: JsonValue): JsonValue {
            if (!text.startsWith(word, index)) fail("invalid literal")
            index += word.length
            return value
        }

        fun obj(depth: Int): JsonValue {
            index++
            val members = mutableListOf<Pair<String, JsonValue>>()
            skipWhitespace()
            if (index < text.length && text[index] == '}') { index++; return JsonValue.Obj(members) }
            while (true) {
                skipWhitespace()
                if (index >= text.length || text[index] != '"') fail("expected a key")
                val key = (str() as JsonValue.Str).value
                skipWhitespace()
                if (index >= text.length || text[index] != ':') fail("expected ':'")
                index++
                skipWhitespace()
                members += key to value(depth + 1)
                skipWhitespace()
                if (index >= text.length) fail("unexpected end")
                when (text[index]) {
                    ',' -> index++
                    '}' -> { index++; return JsonValue.Obj(members) }
                    else -> fail("expected ',' or '}'")
                }
            }
        }

        fun arr(depth: Int): JsonValue {
            index++
            val items = mutableListOf<JsonValue>()
            skipWhitespace()
            if (index < text.length && text[index] == ']') { index++; return JsonValue.Arr(items) }
            while (true) {
                skipWhitespace()
                items += value(depth + 1)
                skipWhitespace()
                if (index >= text.length) fail("unexpected end")
                when (text[index]) {
                    ',' -> index++
                    ']' -> { index++; return JsonValue.Arr(items) }
                    else -> fail("expected ',' or ']'")
                }
            }
        }

        /** Lone surrogates become U+FFFD (as the references compare keys) and mark the string. */
        fun str(): JsonValue {
            index++
            val units = StringBuilder()
            while (true) {
                if (index >= text.length) fail("unterminated string")
                val char = text[index]
                if (char == '"') { index++; break }
                if (char.code < 0x20) fail("control character in string")
                if (char != '\\') { units.append(char); index++; continue }
                index++
                if (index >= text.length) fail("unterminated escape")
                val escape = text[index++]
                when (escape) {
                    '"' -> units.append('"')
                    '\\' -> units.append('\\')
                    '/' -> units.append('/')
                    'b' -> units.append('\b')
                    'f' -> units.append('\u000c')
                    'n' -> units.append('\n')
                    'r' -> units.append('\r')
                    't' -> units.append('\t')
                    'u' -> {
                        if (index + 4 > text.length) fail("invalid \\u escape")
                        val hex = text.substring(index, index + 4)
                        if (!hex.all { Character.digit(it, 16) >= 0 }) fail("invalid \\u escape")
                        units.append(hex.toInt(16).toChar())
                        index += 4
                    }
                    else -> fail("invalid escape")
                }
            }
            var wellFormed = true
            val out = StringBuilder(units.length)
            var position = 0
            while (position < units.length) {
                val unit = units[position]
                if (Character.isHighSurrogate(unit) && position + 1 < units.length && Character.isLowSurrogate(units[position + 1])) {
                    out.append(unit).append(units[position + 1])
                    position += 2
                    continue
                }
                if (Character.isSurrogate(unit)) {
                    wellFormed = false
                    out.append('�')
                } else {
                    out.append(unit)
                }
                position++
            }
            return JsonValue.Str(out.toString(), wellFormed)
        }

        fun number(): JsonValue {
            val start = index
            if (index < text.length && text[index] == '-') index++
            if (index >= text.length || text[index] !in '0'..'9') fail("invalid number")
            if (text[index] == '0') index++ else while (index < text.length && text[index] in '0'..'9') index++
            if (index < text.length && text[index] == '.') {
                index++
                val digits = index
                while (index < text.length && text[index] in '0'..'9') index++
                if (index == digits) fail("invalid fraction")
            }
            if (index < text.length && (text[index] == 'e' || text[index] == 'E')) {
                index++
                if (index < text.length && (text[index] == '+' || text[index] == '-')) index++
                val digits = index
                while (index < text.length && text[index] in '0'..'9') index++
                if (index == digits) fail("invalid exponent")
            }
            return JsonValue.Num(text.substring(start, index).toDouble())
        }
    }
}

/** Strict object access: unknown members refused, required members present. */
internal class StrictObject(val value: JsonValue, allowed: Set<String>, private val what: String, private val error: (String) -> Exception) {
    init {
        val members = value.members ?: throw error("$what is not an object")
        val seen = HashSet<String>()
        for ((key, _) in members) if (key !in allowed || !seen.add(key)) throw error("$what: $key")
    }

    fun string(key: String): String = value[key]?.string ?: throw error("$what: $key")

    fun integer(key: String, range: LongRange = 0L..9_007_199_254_740_991L): Long {
        val number = value[key]?.integer ?: throw error("$what: $key")
        if (number !in range) throw error("$what: $key")
        return number
    }

    fun array(key: String): List<JsonValue> = value[key]?.array ?: throw error("$what: $key")
}
