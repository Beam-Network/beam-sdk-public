package network.beam.media.contracts

import org.bouncycastle.crypto.params.Ed25519PublicKeyParameters
import org.bouncycastle.crypto.signers.Ed25519Signer

/** Token roles: `admin` includes `publish`, `publish` includes `subscribe`. */
enum class MediaTokenRole(val wire: String, private val rank: Int) {
    SUBSCRIBE("subscribe", 1), PUBLISH("publish", 2), ADMIN("admin", 3);

    fun includes(other: MediaTokenRole): Boolean = rank >= other.rank

    companion object {
        fun of(wire: String): MediaTokenRole? = entries.firstOrNull { it.wire == wire }
    }
}

/**
 * Publish sources; `trackNumber` is the SFrame instance offset (section 7.3). `custom` and `music` (S64: stereo audio
 * without DTX, never a speaker) take the next free number from 4 upward per sender (MediaKeyRing.allocateInstance).
 */
enum class TrackSource(val wire: String, val trackNumber: Int) {
    CAMERA("camera", 0), MICROPHONE("microphone", 1), SCREEN("screen", 2), SCREEN_AUDIO("screen_audio", 3), CUSTOM("custom", 4),
    MUSIC("music", 4);

    companion object {
        fun of(wire: String): TrackSource? = entries.firstOrNull { it.wire == wire }
    }
}

/** Participant kind (S63): the optional `kind` claim; absent means `human`. */
enum class ParticipantKind(val wire: String) {
    HUMAN("human"), BOT("bot");

    companion object {
        fun of(wire: String): ParticipantKind? = entries.firstOrNull { it.wire == wire }
    }
}

val BROAD_REGIONS = setOf("wnam", "enam", "sam", "weur", "eeur", "apac", "oc", "afr", "me")

enum class MediaTokenErrorCode(val wire: String) {
    MALFORMED("token_malformed"),
    UNSUPPORTED_VERSION("token_unsupported_version"),
    KEY_UNKNOWN("token_key_unknown"),
    SIGNATURE_INVALID("token_signature_invalid"),
    CLAIMS_INVALID("token_claims_invalid"),
    AUDIENCE_MISMATCH("token_audience_mismatch"),
    PROJECT_MISMATCH("token_project_mismatch"),
    SESSION_MISMATCH("token_session_mismatch"),
    NOT_YET_VALID("token_not_yet_valid"),
    EXPIRED("token_expired"),
    REVOKED("token_revoked"),
    ROLE_FORBIDDEN("token_role_forbidden"),
    GRANT_ONLY("token_grant_only"),
    TRACK_FORBIDDEN("token_track_forbidden");

    companion object {
        fun of(wire: String): MediaTokenErrorCode? = entries.firstOrNull { it.wire == wire }
    }
}

class MediaTokenException(val code: MediaTokenErrorCode, val detail: String = "") :
    Exception(if (detail.isEmpty()) code.wire else "${code.wire}: $detail")

/** beam-media-token/v1 claims (section 5.2). */
data class MediaTokenClaims(
    val aud: String,
    val kid: String,
    val project: String,
    val session: String,
    val role: MediaTokenRole,
    val identity: String,
    val name: String? = null,
    val tracks: List<TrackSource>? = null,
    val region: String? = null,
    val meta: String? = null,
    val iat: Long,
    val nbf: Long? = null,
    val exp: Long,
    val nonce: String,
    /** S63: `human` (also when null) or `bot`. Last, with a default, so positional callers from before S63 still compile. */
    val kind: ParticipantKind? = null,
) {
    val notBefore: Long get() = maxOf(iat, nbf ?: iat)

    /** Throws token_claims_invalid when a claim breaks section 5.2. */
    fun validate() {
        fun invalid(detail: String) = MediaTokenException(MediaTokenErrorCode.CLAIMS_INVALID, detail)
        if (!Patterns.printable(aud)) throw invalid("aud")
        if (!MediaToken.validKid(kid)) throw invalid("kid")
        if ((kid.startsWith(MediaToken.SERVICE_KEY_PREFIX) && !MediaToken.isServiceKid(kid)) ||
            (kid.startsWith(MediaToken.MANAGED_KEY_PREFIX) && !MediaToken.isManagedKid(kid))) throw invalid("kid")
        if (!Patterns.id(project)) throw invalid("project")
        if (!Patterns.id(session)) throw invalid("session")
        if (!Patterns.printable(identity)) throw invalid("identity")
        val serviceKey = kid.startsWith(MediaToken.SERVICE_KEY_PREFIX)
        val serviceIdentity = identity.startsWith("node:") || identity.startsWith("audit:")
        if (serviceKey != serviceIdentity) throw invalid("identity")
        if (identity.startsWith("member:") && !kid.startsWith(MediaToken.MANAGED_KEY_PREFIX)) throw invalid("identity")
        // Ingest grants (S60): stream_key:* identities are reserved for managed keys.
        if (identity.startsWith("stream_key:") && !kid.startsWith(MediaToken.MANAGED_KEY_PREFIX)) throw invalid("identity")
        if (name != null) {
            val count = name.codePointCount(0, name.length)
            if (count < 1 || count > 64 || !MediaToken.textAllowed(name)) throw invalid("name")
        }
        if (tracks != null) {
            if (role == MediaTokenRole.SUBSCRIBE || tracks.isEmpty() || tracks.size > TrackSource.entries.size || tracks.toSet().size != tracks.size) {
                throw invalid("tracks")
            }
        }
        if (region != null && region !in BROAD_REGIONS) throw invalid("region")
        if (meta != null && (meta.toByteArray(Charsets.UTF_8).size > 512 || !MediaToken.textAllowed(meta))) throw invalid("meta")
        val max = 9_007_199_254_740_991L
        if (iat < 0 || iat > max || exp < 0 || exp > max || exp <= iat || exp - iat > MediaToken.MAX_LIFETIME_SECONDS) throw invalid("exp")
        if (nbf != null && (nbf < 0 || nbf > max || nbf < iat || nbf >= exp)) throw invalid("nbf")
        if (!Patterns.charset(nonce, 16, 64, "_-")) throw invalid("nonce")
    }

    /** Canonical payload of section 5.3: claim order, compact, minimal escaping. */
    fun canonicalPayload(): ByteArray {
        val parts = mutableListOf<String>()
        fun text(key: String, value: String) { parts += "\"$key\":${StrictJson.quote(value)}" }
        text("aud", aud)
        text("kid", kid)
        text("project", project)
        text("session", session)
        text("role", role.wire)
        text("identity", identity)
        name?.let { text("name", it) }
        tracks?.let { list -> parts += "\"tracks\":[" + list.joinToString(",") { StrictJson.quote(it.wire) } + "]" }
        region?.let { text("region", it) }
        meta?.let { text("meta", it) }
        kind?.let { text("kind", it.wire) }
        parts += "\"iat\":$iat"
        nbf?.let { parts += "\"nbf\":$it" }
        parts += "\"exp\":$exp"
        text("nonce", nonce)
        return ("{" + parts.joinToString(",") + "}").toByteArray(Charsets.UTF_8)
    }
}

data class MediaTokenKey(val kid: String, val publicKey: String, val maxRole: MediaTokenRole? = null)

data class MediaTokenDenyList(
    val nonces: List<Pair<String, Long>> = emptyList(),
    val identities: List<Pair<String, Long>> = emptyList(),
)

/**
 * beam-media-token/v1 (section 5). Mobile SDKs parse tokens and never mint them (minting belongs
 * to customer backends and Core); `MediaTokenVerifier` implements the offline verification.
 */
object MediaToken {
    const val PREFIX = "bmt1."
    const val MAX_LENGTH = 4096
    const val MAX_PAYLOAD_BYTES = 2048
    const val CLOCK_SKEW_SECONDS = 60L
    const val MAX_LIFETIME_SECONDS = 86_400L
    const val DEFAULT_AUDIENCE = "beam-media"
    internal const val SERVICE_KEY_PREFIX = "beam-svc-"
    internal const val MANAGED_KEY_PREFIX = "mk-"
    private val CLAIM_NAMES = setOf("aud", "kid", "project", "session", "role", "identity", "name", "tracks", "region", "meta", "kind", "iat", "nbf", "exp", "nonce")

    internal fun validKid(kid: String) = Patterns.charset(kid, 1, 64, "._-")

    /** The error code of a token holder refused by an `e2ee` session with MLS keys (sections 7.6, 8.3). */
    const val E2EE_MEMBERS_ONLY = "e2ee_members_only"

    /**
     * Members-only admission (S39): an `e2ee` session whose key provider is `mls` admits room members
     * (`member:*`) and the session's own nodes (`node:*`) only; every other identity, `audit:*` probes
     * and auditors included, is refused. Other sessions admit any verified token.
     */
    fun membersOnlyRefused(mode: String, keyProvider: String?, identity: String): Boolean {
        if (mode != "e2ee" || keyProvider != "mls") return false
        return !identity.startsWith("member:") && !identity.startsWith("node:")
    }

    internal fun isServiceKid(kid: String): Boolean {
        if (!kid.startsWith(SERVICE_KEY_PREFIX)) return false
        val rest = kid.substring(SERVICE_KEY_PREFIX.length)
        return rest.length in 1..48 && rest.all { Patterns.isLowerAlnum(it) || it == '-' }
    }

    internal fun isManagedKid(kid: String): Boolean {
        if (!kid.startsWith(MANAGED_KEY_PREFIX)) return false
        val rest = kid.substring(MANAGED_KEY_PREFIX.length)
        return rest.length == 26 && rest.all(Patterns::isLowerAlnum)
    }

    /** Free text (name, meta): no C0/C1 controls, DEL, U+2028, U+2029 or U+FFFD. */
    internal fun textAllowed(value: String): Boolean {
        var index = 0
        while (index < value.length) {
            val code = value.codePointAt(index)
            if (code < 0x20 || code in 0x7f..0x9f || code == 0x2028 || code == 0x2029 || code == 0xfffd) return false
            if (code in 0xd800..0xdfff) return false
            index += Character.charCount(code)
        }
        return true
    }

    internal class Parsed(
        val claims: MediaTokenClaims?,
        val kid: String,
        val payloadText: String,
        val signature: ByteArray,
        /** A claim error found while parsing, reported only after the signature check. */
        val deferred: MediaTokenException?,
    )

    internal fun parseStructure(token: String): Parsed {
        if (token.toByteArray(Charsets.UTF_8).size > MAX_LENGTH) throw MediaTokenException(MediaTokenErrorCode.MALFORMED, "too long")
        if (!token.startsWith(PREFIX)) {
            if (Regex("^bmt[0-9]+\\.").containsMatchIn(token)) throw MediaTokenException(MediaTokenErrorCode.UNSUPPORTED_VERSION)
            throw MediaTokenException(MediaTokenErrorCode.MALFORMED, "prefix")
        }
        val parts = token.substring(PREFIX.length).split(".")
        if (parts.size != 2) throw MediaTokenException(MediaTokenErrorCode.MALFORMED, "parts")
        val payload = MediaEncoding.decodeB64url(parts[0])
        if (payload == null || payload.isEmpty() || payload.size > MAX_PAYLOAD_BYTES) throw MediaTokenException(MediaTokenErrorCode.MALFORMED, "payload")
        val signature = MediaEncoding.decodeB64url(parts[1])
        if (signature == null || signature.size != 64) throw MediaTokenException(MediaTokenErrorCode.MALFORMED, "signature")
        val value = try {
            StrictJson.parse(payload)
        } catch (error: JsonParseException) {
            throw MediaTokenException(MediaTokenErrorCode.MALFORMED, "payload JSON")
        }
        val members = value.members ?: throw MediaTokenException(MediaTokenErrorCode.MALFORMED, "payload JSON")
        val seen = HashSet<String>()
        for ((key, _) in members) if (!seen.add(key)) throw MediaTokenException(MediaTokenErrorCode.MALFORMED, "duplicate claim")
        val kid = value["kid"]?.string
        if (kid == null || !validKid(kid)) throw MediaTokenException(MediaTokenErrorCode.CLAIMS_INVALID, "kid")
        return try {
            Parsed(claims(value), kid, parts[0], signature, null)
        } catch (error: MediaTokenException) {
            Parsed(null, kid, parts[0], signature, error)
        }
    }

    private fun claims(value: JsonValue): MediaTokenClaims {
        fun invalid(detail: String) = MediaTokenException(MediaTokenErrorCode.CLAIMS_INVALID, detail)
        for ((key, _) in value.members.orEmpty()) if (key !in CLAIM_NAMES) throw invalid("unknown claim $key")
        fun text(key: String): String {
            val item = value[key] as? JsonValue.Str ?: throw invalid(key)
            if (!item.wellFormed) throw invalid(key)
            return item.value
        }
        fun optionalText(key: String): String? = if (value[key] == null) null else text(key)
        fun integer(key: String): Long = value[key]?.safeInteger ?: throw invalid(key)
        val aud = text("aud")
        val kid = text("kid")
        val project = text("project")
        val session = text("session")
        val role = MediaTokenRole.of(text("role")) ?: throw invalid("role")
        val identity = text("identity")
        val nonce = text("nonce")
        val name = optionalText("name")
        val region = optionalText("region")
        val meta = optionalText("meta")
        val kind = optionalText("kind")?.let { ParticipantKind.of(it) ?: throw invalid("kind") }
        val tracks = value["tracks"]?.let { tracksValue ->
            val items = tracksValue.array ?: throw invalid("tracks")
            items.map { item -> item.string?.let(TrackSource::of) ?: throw invalid("tracks") }
        }
        val iat = integer("iat")
        val exp = integer("exp")
        val nbf = if (value["nbf"] != null) integer("nbf") else null
        return MediaTokenClaims(aud, kid, project, session, role, identity, name, tracks, region, meta, iat, nbf, exp, nonce, kind)
    }

    /**
     * Decodes a token's claims without checking its signature: what an SDK learns from the token it
     * was handed (session, role, expiry). Never use this to authorise anything.
     */
    fun parseUnverified(token: String): MediaTokenClaims {
        val parsed = parseStructure(token)
        parsed.deferred?.let { throw it }
        val claims = parsed.claims ?: throw MediaTokenException(MediaTokenErrorCode.CLAIMS_INVALID)
        claims.validate()
        return claims
    }

    /** Checks verified claims for an action: the role it needs and, for a publish, the source. */
    fun authorize(claims: MediaTokenClaims, role: MediaTokenRole, trackSource: String?) {
        if (!claims.role.includes(role)) throw MediaTokenException(MediaTokenErrorCode.ROLE_FORBIDDEN)
        if (!trackSource.isNullOrEmpty()) {
            val source = TrackSource.of(trackSource) ?: throw MediaTokenException(MediaTokenErrorCode.TRACK_FORBIDDEN, trackSource)
            if (claims.tracks != null && source !in claims.tracks) throw MediaTokenException(MediaTokenErrorCode.TRACK_FORBIDDEN, trackSource)
        }
    }

    /** Ed25519 (RFC 8032) verification. */
    fun ed25519Verify(publicKey: ByteArray, message: ByteArray, signature: ByteArray): Boolean {
        if (publicKey.size != 32 || signature.size != 64) return false
        return try {
            val verifier = Ed25519Signer()
            verifier.init(false, Ed25519PublicKeyParameters(publicKey, 0))
            verifier.update(message, 0, message.size)
            verifier.verifySignature(signature)
        } catch (error: IllegalArgumentException) {
            false
        }
    }
}

/** A verify context with keys and deny list indexed; build one per topology revision (section 5.6). */
class MediaTokenVerifier(
    val audience: String,
    val project: String,
    val session: String,
    keys: List<MediaTokenKey>,
    deny: MediaTokenDenyList,
) {
    private val keys = LinkedHashMap<String, ByteArray?>()
    private val maxRoles = HashMap<String, MediaTokenRole>()
    private val deniedNonces = deny.nonces.map { it.first }.toHashSet()
    private val deniedIdentities = HashMap<String, Long>()

    init {
        for (key in keys) {
            if (this.keys.containsKey(key.kid)) continue
            val raw = MediaEncoding.decodeB64url(key.publicKey)
            this.keys[key.kid] = if (raw != null && raw.size == 32) raw else null
            key.maxRole?.let { maxRoles[key.kid] = it }
        }
        for ((identity, until) in deny.identities) {
            if (until > (deniedIdentities[identity] ?: -1L)) deniedIdentities[identity] = until
        }
    }

    /** Section 5.4, steps in order; the first failure is thrown. */
    fun verify(token: String, now: Long): MediaTokenClaims {
        val parsed = MediaToken.parseStructure(token)
        val publicKey = keys[parsed.kid] ?: throw MediaTokenException(MediaTokenErrorCode.KEY_UNKNOWN, parsed.kid)
        if (!MediaToken.ed25519Verify(publicKey, (MediaToken.PREFIX + parsed.payloadText).toByteArray(Charsets.US_ASCII), parsed.signature)) {
            throw MediaTokenException(MediaTokenErrorCode.SIGNATURE_INVALID)
        }
        parsed.deferred?.let { throw it }
        val claims = parsed.claims ?: throw MediaTokenException(MediaTokenErrorCode.CLAIMS_INVALID)
        claims.validate()
        if (claims.aud != audience) throw MediaTokenException(MediaTokenErrorCode.AUDIENCE_MISMATCH)
        if (claims.project != project) throw MediaTokenException(MediaTokenErrorCode.PROJECT_MISMATCH)
        if (claims.session != session) throw MediaTokenException(MediaTokenErrorCode.SESSION_MISMATCH)
        if (now + MediaToken.CLOCK_SKEW_SECONDS < claims.notBefore) throw MediaTokenException(MediaTokenErrorCode.NOT_YET_VALID)
        if (now - MediaToken.CLOCK_SKEW_SECONDS >= claims.exp) throw MediaTokenException(MediaTokenErrorCode.EXPIRED)
        if (revoked(claims.nonce, claims.identity, now)) throw MediaTokenException(MediaTokenErrorCode.REVOKED)
        val maxRole = maxRoles[claims.kid]
        if (maxRole != null && !maxRole.includes(claims.role)) throw MediaTokenException(MediaTokenErrorCode.ROLE_FORBIDDEN, "above the key's max_role")
        // An ingest grant is accepted only by an ingest node's grant check (step 13, S60).
        if (claims.identity.startsWith("stream_key:")) throw MediaTokenException(MediaTokenErrorCode.GRANT_ONLY)
        return claims
    }

    fun revoked(nonce: String, identity: String, now: Long): Boolean {
        if (nonce in deniedNonces) return true
        val until = deniedIdentities[identity] ?: return false
        return now < until
    }
}
