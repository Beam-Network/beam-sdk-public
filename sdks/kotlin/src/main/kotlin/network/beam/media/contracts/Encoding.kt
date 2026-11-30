package network.beam.media.contracts

import java.security.MessageDigest

/** Byte-string helpers of the media contracts (docs/media-delivery.md conventions). */
object MediaEncoding {
    private const val ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
    private val REVERSE = IntArray(256) { -1 }.also { table -> ALPHABET.forEachIndexed { index, char -> table[char.code] = index } }

    /** Unpadded base64url (RFC 4648 section 5). */
    fun b64url(data: ByteArray): String {
        val out = StringBuilder((data.size * 4 + 2) / 3)
        var index = 0
        while (index + 3 <= data.size) {
            val value = (data[index].toInt() and 0xff shl 16) or (data[index + 1].toInt() and 0xff shl 8) or (data[index + 2].toInt() and 0xff)
            out.append(ALPHABET[value shr 18 and 63]).append(ALPHABET[value shr 12 and 63]).append(ALPHABET[value shr 6 and 63]).append(ALPHABET[value and 63])
            index += 3
        }
        when (data.size - index) {
            1 -> {
                val value = data[index].toInt() and 0xff shl 16
                out.append(ALPHABET[value shr 18 and 63]).append(ALPHABET[value shr 12 and 63])
            }
            2 -> {
                val value = (data[index].toInt() and 0xff shl 16) or (data[index + 1].toInt() and 0xff shl 8)
                out.append(ALPHABET[value shr 18 and 63]).append(ALPHABET[value shr 12 and 63]).append(ALPHABET[value shr 6 and 63])
            }
        }
        return out.toString()
    }

    /** Strict unpadded base64url: no padding, no foreign character, zero trailing bits; else null. */
    fun decodeB64url(text: String): ByteArray? {
        if (text.length % 4 == 1) return null
        val out = java.io.ByteArrayOutputStream(text.length * 3 / 4)
        var buffer = 0
        var bits = 0
        for (char in text) {
            if (char.code > 255) return null
            val value = REVERSE[char.code]
            if (value < 0) return null
            buffer = (buffer shl 6) or value
            bits += 6
            if (bits >= 8) {
                bits -= 8
                out.write(buffer shr bits and 0xff)
            }
        }
        if (bits > 0 && buffer and ((1 shl bits) - 1) != 0) return null
        return out.toByteArray()
    }

    fun hex(data: ByteArray): String {
        val digits = "0123456789abcdef"
        val out = StringBuilder(data.size * 2)
        for (byte in data) {
            val value = byte.toInt() and 0xff
            out.append(digits[value shr 4]).append(digits[value and 15])
        }
        return out.toString()
    }

    fun fromHex(text: String): ByteArray? {
        if (text.length % 2 != 0) return null
        val out = ByteArray(text.length / 2)
        for (index in out.indices) {
            val high = Character.digit(text[index * 2], 16)
            val low = Character.digit(text[index * 2 + 1], 16)
            if (high < 0 || low < 0) return null
            out[index] = ((high shl 4) or low).toByte()
        }
        return out
    }

    fun isLowerHex(text: String, length: Int): Boolean =
        text.length == length && text.all { it in '0'..'9' || it in 'a'..'f' }

    fun sha256(data: ByteArray): ByteArray = MessageDigest.getInstance("SHA-256").digest(data)

    /** Big-endian bytes of value on exactly length bytes. */
    fun bigEndian(value: Long, length: Int): ByteArray {
        val out = ByteArray(length)
        var rest = value
        for (index in length - 1 downTo 0) {
            out[index] = (rest and 0xff).toByte()
            rest = rest ushr 8
        }
        return out
    }

    fun constantTimeEqual(left: ByteArray, right: ByteArray): Boolean = MessageDigest.isEqual(left, right)
}

/** Patterns of the contracts as character checks. */
internal object Patterns {
    fun printable(text: String, max: Int = 128): Boolean {
        val bytes = text.toByteArray(Charsets.UTF_8)
        return bytes.size in 1..max && bytes.all { it in 0x21..0x7e }
    }

    fun charset(text: String, min: Int, max: Int, extra: String): Boolean =
        text.length in min..max && text.all { isAlnum(it) || extra.indexOf(it) >= 0 }

    fun isAlnum(char: Char): Boolean = char in '0'..'9' || char in 'A'..'Z' || char in 'a'..'z'
    fun isLowerAlnum(char: Char): Boolean = char in '0'..'9' || char in 'a'..'z'

    /** `^[A-Za-z0-9_-]{1,64}$` */
    fun id(text: String): Boolean = charset(text, 1, 64, "_-")

    /** `^[a-z0-9][a-z0-9-]{0,62}$` */
    fun nodeId(text: String): Boolean =
        text.length in 1..63 && isLowerAlnum(text[0]) && text.all { isLowerAlnum(it) || it == '-' }
}
