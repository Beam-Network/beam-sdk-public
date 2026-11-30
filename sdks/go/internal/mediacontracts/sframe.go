package mediacontracts

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math/bits"
	"sync"
)

// beam-sframe-v1 (docs/media-delivery.md section 7): RFC 9605 SFrame with cipher suite
// AES_128_GCM_SHA256_128, keys from the MLS exporter (RFC 9605 section 5.2) or from the
// customer key provider, a KID of sender slot(16) | instance(24) | sender index(16) |
// epoch(8), and a codec-defined clear prefix authenticated as SFrame metadata.

const (
	SFrameScheme          = "beam-sframe-v1"
	SFrameCipherSuite     = 0x0004 // AES_128_GCM_SHA256_128
	SFrameKeyBytes        = 16     // AEAD.Nk, also the base key length
	SFrameNonceBytes      = 12     // AEAD.Nn
	SFrameTagBytes        = 16     // AEAD.Nt
	SFrameHashBytes       = 32     // Hash.Nh
	SFrameEpochBits       = 8
	SFrameSenderIndexBits = 16
	SFrameInstanceBits    = 24
	SFrameSenderSlotBits  = 16
	// SFrameReplayWindow is how many counters below the highest seen a receiver tracks per KID.
	SFrameReplayWindow = 1024
	// SFrameMLSExporterLabel and an empty context are the RFC 9605 section 5.2 exporter call.
	SFrameMLSExporterLabel = "SFrame 1.0 Base Key"
	// SFrameCustomerKeySalt is the HKDF salt of DeriveCustomerBaseKey.
	SFrameCustomerKeySalt = "beam-sframe-v1 customer key"
)

var (
	ErrSFrameHeader         = errors.New("sframe: invalid header")
	ErrSFrameAuthentication = errors.New("sframe: authentication failed")
	ErrSFrameKID            = errors.New("sframe: invalid KID fields")
	ErrSFrameCodec          = errors.New("sframe: codec not allowed with beam-sframe-v1")
	ErrSFrameFrame          = errors.New("sframe: frame shorter than its clear prefix")
	ErrSFrameNoKey          = errors.New("sframe: no key for KID")
	ErrSFrameReplay         = errors.New("sframe: replayed or too old counter")
	ErrSFrameExhausted      = errors.New("sframe: counter exhausted")
	ErrSFrameLength         = errors.New("sframe: derived length out of range")
	ErrSFrameKIDLimit       = errors.New("sframe: too many KIDs held by the receiver")
)

// EncodeSFrameHeader encodes KID and CTR per RFC 9605 section 4.3 (minimal lengths).
func EncodeSFrameHeader(kid, ctr uint64) []byte {
	header := []byte{0}
	var kidBytes, ctrBytes []byte
	if kid < 8 {
		header[0] |= byte(kid) << 4
	} else {
		kidBytes = minimalBigEndian(kid)
		header[0] |= 0x80 | byte(len(kidBytes)-1)<<4
	}
	if ctr < 8 {
		header[0] |= byte(ctr)
	} else {
		ctrBytes = minimalBigEndian(ctr)
		header[0] |= 0x08 | byte(len(ctrBytes)-1)
	}
	header = append(header, kidBytes...)
	return append(header, ctrBytes...)
}

func minimalBigEndian(value uint64) []byte {
	length := (bits.Len64(value) + 7) / 8
	if length == 0 {
		length = 1
	}
	out := make([]byte, length)
	for i := length - 1; i >= 0; i-- {
		out[i] = byte(value)
		value >>= 8
	}
	return out
}

// DecodeSFrameHeader parses a header at the start of data and returns KID, CTR and the
// header length. Extended fields must use the minimal encoding (RFC 9605 section 4.3).
func DecodeSFrameHeader(data []byte) (kid, ctr uint64, length int, err error) {
	if len(data) < 1 {
		return 0, 0, 0, ErrSFrameHeader
	}
	config := data[0]
	offset := 1
	readField := func(extended bool, value byte) (uint64, error) {
		if !extended {
			return uint64(value), nil
		}
		size := int(value) + 1
		if len(data) < offset+size {
			return 0, ErrSFrameHeader
		}
		var result uint64
		for _, b := range data[offset : offset+size] {
			result = result<<8 | uint64(b)
		}
		if result < 8 || len(minimalBigEndian(result)) != size {
			return 0, ErrSFrameHeader
		}
		offset += size
		return result, nil
	}
	if kid, err = readField(config&0x80 != 0, (config>>4)&0x07); err != nil {
		return 0, 0, 0, err
	}
	if ctr, err = readField(config&0x08 != 0, config&0x07); err != nil {
		return 0, 0, 0, err
	}
	return kid, ctr, offset, nil
}

func hkdfExtract(salt, ikm []byte) []byte {
	if salt == nil {
		salt = []byte{}
	}
	mac := hmac.New(sha256.New, salt)
	mac.Write(ikm)
	return mac.Sum(nil)
}

// hkdfExpand is RFC 5869 HKDF-Expand with SHA-256; callers keep length within 255 * 32.
func hkdfExpand(prk, info []byte, length int) []byte {
	if length < 0 || length > 255*sha256.Size {
		panic("hkdf: length out of range")
	}
	var out, previous []byte
	for counter := byte(1); len(out) < length; counter++ {
		mac := hmac.New(sha256.New, prk)
		mac.Write(previous)
		mac.Write(info)
		mac.Write([]byte{counter})
		previous = mac.Sum(nil)
		out = append(out, previous...)
	}
	return out[:length]
}

// DeriveSFrameKeySalt is RFC 9605 section 4.4.2 for cipher suite 0x0004.
func DeriveSFrameKeySalt(kid uint64, baseKey []byte) (key, salt []byte) {
	secret := hkdfExtract(nil, baseKey)
	suffix := make([]byte, 10)
	binary.BigEndian.PutUint64(suffix, kid)
	binary.BigEndian.PutUint16(suffix[8:], SFrameCipherSuite)
	key = hkdfExpand(secret, append([]byte("SFrame 1.0 Secret key "), suffix...), SFrameKeyBytes)
	salt = hkdfExpand(secret, append([]byte("SFrame 1.0 Secret salt "), suffix...), SFrameNonceBytes)
	return key, salt
}

func sframeNonce(salt []byte, ctr uint64) []byte {
	nonce := make([]byte, SFrameNonceBytes)
	binary.BigEndian.PutUint64(nonce[SFrameNonceBytes-8:], ctr)
	for i := range nonce {
		nonce[i] ^= salt[i]
	}
	return nonce
}

func sframeAEAD(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// SFrameEncrypt is RFC 9605 section 4.4.3: it returns header || ciphertext || tag.
func SFrameEncrypt(baseKey []byte, kid, ctr uint64, metadata, plaintext []byte) ([]byte, error) {
	if len(baseKey) != SFrameKeyBytes {
		return nil, errors.New("sframe: base key must be 16 bytes")
	}
	key, salt := DeriveSFrameKeySalt(kid, baseKey)
	aead, err := sframeAEAD(key)
	if err != nil {
		return nil, err
	}
	header := EncodeSFrameHeader(kid, ctr)
	aad := append(append([]byte{}, header...), metadata...)
	return aead.Seal(append([]byte{}, header...), sframeNonce(salt, ctr), plaintext, aad), nil
}

// SFrameDecrypt is RFC 9605 section 4.4.4. baseKeyForKID returns nil for an unknown KID.
func SFrameDecrypt(baseKeyForKID func(kid uint64) []byte, metadata, ciphertext []byte) (plaintext []byte, kid, ctr uint64, err error) {
	kid, ctr, headerLength, err := DecodeSFrameHeader(ciphertext)
	if err != nil {
		return nil, 0, 0, err
	}
	baseKey := baseKeyForKID(kid)
	if len(baseKey) != SFrameKeyBytes {
		return nil, kid, ctr, ErrSFrameNoKey
	}
	if len(ciphertext)-headerLength < SFrameTagBytes {
		return nil, kid, ctr, ErrSFrameAuthentication
	}
	key, salt := DeriveSFrameKeySalt(kid, baseKey)
	aead, err := sframeAEAD(key)
	if err != nil {
		return nil, kid, ctr, err
	}
	aad := append(append([]byte{}, ciphertext[:headerLength]...), metadata...)
	plaintext, err = aead.Open(nil, sframeNonce(salt, ctr), ciphertext[headerLength:], aad)
	if err != nil {
		return nil, kid, ctr, ErrSFrameAuthentication
	}
	return plaintext, kid, ctr, nil
}

// SFrameKID composes a beam-sframe-v1 KID: sender slot (16 bits) | instance (24 bits) |
// sender index (16 bits) | epoch (low 8 bits of the full key epoch).
func SFrameKID(senderSlot uint16, instance uint32, senderIndex uint16, epoch uint64) uint64 {
	return uint64(senderSlot)<<48 | uint64(instance&0xffffff)<<24 | uint64(senderIndex)<<8 | epoch&0xff
}

// SplitSFrameKID returns the fields of a KID.
func SplitSFrameKID(kid uint64) (senderSlot uint16, instance uint32, senderIndex uint16, epochBits uint8) {
	return uint16(kid >> 48), uint32(kid>>24) & 0xffffff, uint16(kid >> 8), uint8(kid)
}

// MLS RFC 9420 section 5.1.3 / 8: ExpandWithLabel with the "MLS 1.0 " label prefix and
// variable-length vectors (section 2.1.2), for MLS cipher suites with HKDF-SHA256.
func mlsVarint(length int) []byte {
	switch {
	case length < 1<<6:
		return []byte{byte(length)}
	case length < 1<<14:
		return []byte{0x40 | byte(length>>8), byte(length)}
	default:
		return []byte{0x80 | byte(length>>24), byte(length >> 16), byte(length >> 8), byte(length)}
	}
}

func mlsExpandWithLabel(secret []byte, label string, context []byte, length int) []byte {
	fullLabel := append([]byte("MLS 1.0 "), label...)
	info := []byte{byte(length >> 8), byte(length)}
	info = append(info, mlsVarint(len(fullLabel))...)
	info = append(info, fullLabel...)
	info = append(info, mlsVarint(len(context))...)
	info = append(info, context...)
	return hkdfExpand(secret, info, length)
}

// MLSExporter is RFC 9420 section 8.5 for SHA-256 cipher suites:
// ExpandWithLabel(DeriveSecret(exporter_secret, label), "exported", Hash(context), length).
// length is 1 to 255 * 32 (HKDF) and a label or context longer than 2^30 - 1 is refused.
func MLSExporter(exporterSecret []byte, label []byte, context []byte, length int) ([]byte, error) {
	if length < 1 || length > 255*SFrameHashBytes || len(label)+8 >= 1<<30 || len(context) >= 1<<30 {
		return nil, ErrSFrameLength
	}
	derived := mlsExpandWithLabel(exporterSecret, string(label), nil, SFrameHashBytes)
	contextHash := sha256.Sum256(context)
	return mlsExpandWithLabel(derived, "exported", contextHash[:], length), nil
}

// SFrameBaseKeyFromMLS derives the beam-sframe-v1 base key of an MLS epoch from that
// epoch's exporter secret: MLS-Exporter("SFrame 1.0 Base Key", "", 16).
func SFrameBaseKeyFromMLS(exporterSecret []byte) []byte {
	key, _ := MLSExporter(exporterSecret, []byte(SFrameMLSExporterLabel), nil, SFrameKeyBytes)
	return key
}

// DeriveCustomerBaseKey is the recommended customer-backend base key of a session epoch:
// HKDF-SHA256(salt="beam-sframe-v1 customer key", ikm=master secret,
// info=UTF-8(session_id) || 0x00 || uint64be(epoch), L=16).
func DeriveCustomerBaseKey(masterSecret []byte, sessionID string, epoch uint64) []byte {
	info := append([]byte(sessionID), 0)
	info = binary.BigEndian.AppendUint64(info, epoch)
	return hkdfExpand(hkdfExtract([]byte(SFrameCustomerKeySalt), masterSecret), info, SFrameKeyBytes)
}

// SFrame codecs: beam-sframe-v1 sessions carry Opus audio and VP8 video only.
const (
	SFrameCodecOpus = "opus"
	SFrameCodecVP8  = "vp8"
)

// SFrameClearPrefixLength is how many leading bytes of an encoded frame stay in clear (and
// are authenticated as SFrame metadata): none for Opus; for VP8 the RFC 6386 frame tag and,
// on key frames (bit 0 of the first byte is 0), the start code and dimensions: 10 bytes,
// else 3 bytes. An empty frame, or a VP8 frame shorter than its prefix, is invalid and is
// neither sent nor accepted.
func SFrameClearPrefixLength(codec string, frame []byte) (int, error) {
	if len(frame) == 0 {
		return 0, ErrSFrameFrame
	}
	switch codec {
	case SFrameCodecOpus:
		return 0, nil
	case SFrameCodecVP8:
		prefix := 3
		if frame[0]&0x01 == 0 {
			prefix = 10
		}
		if len(frame) < prefix {
			return 0, ErrSFrameFrame
		}
		return prefix, nil
	default:
		return 0, ErrSFrameCodec
	}
}

// SFrameProtectFrame encrypts one encoded frame into its beam-sframe-v1 form:
// clear prefix || SFrame header || ciphertext || tag, the prefix being the metadata.
func SFrameProtectFrame(codec string, baseKey []byte, kid, ctr uint64, frame []byte) ([]byte, error) {
	prefix, err := SFrameClearPrefixLength(codec, frame)
	if err != nil {
		return nil, err
	}
	sealed, err := SFrameEncrypt(baseKey, kid, ctr, frame[:prefix], frame[prefix:])
	if err != nil {
		return nil, err
	}
	return append(append([]byte{}, frame[:prefix]...), sealed...), nil
}

// SFrameUnprotectFrame reverses SFrameProtectFrame.
func SFrameUnprotectFrame(codec string, baseKeyForKID func(kid uint64) []byte, protected []byte) ([]byte, uint64, uint64, error) {
	prefix, err := SFrameClearPrefixLength(codec, protected)
	if err != nil {
		return nil, 0, 0, err
	}
	plaintext, kid, ctr, err := SFrameDecrypt(baseKeyForKID, protected[:prefix], protected[prefix:])
	if err != nil {
		return nil, kid, ctr, err
	}
	return append(append([]byte{}, protected[:prefix]...), plaintext...), kid, ctr, nil
}

type sframeKeySalt struct {
	baseKey []byte
	aead    cipher.AEAD
	salt    []byte
}

// sframeKeyCache keeps the derived key and salt of each KID (base keys change per epoch).
type sframeKeyCache map[uint64]sframeKeySalt

func (cache sframeKeyCache) get(kid uint64, baseKey []byte) (cipher.AEAD, []byte, error) {
	if entry, ok := cache[kid]; ok && hmac.Equal(entry.baseKey, baseKey) {
		return entry.aead, entry.salt, nil
	}
	key, salt := DeriveSFrameKeySalt(kid, baseKey)
	aead, err := sframeAEAD(key)
	if err != nil {
		return nil, nil, err
	}
	cache[kid] = sframeKeySalt{baseKey: append([]byte{}, baseKey...), aead: aead, salt: salt}
	return aead, salt, nil
}

// SFrameSender is one encryptor instance (one outbound track): its sender index and slot from
// the key provider, a 24-bit instance and a counter per KID. It refuses to reuse a counter and
// is safe for concurrent use (counters are reserved under its lock).
type SFrameSender struct {
	mu          sync.Mutex
	Codec       string
	SenderIndex uint16
	SenderSlot  uint16
	Instance    uint32
	counters    map[uint64]uint64
	exhausted   map[uint64]bool
	keys        sframeKeyCache
}

// NewSFrameSender creates an encryptor; instance is the sender's track number plus a random
// 24-bit start drawn once per process (section 7.3).
func NewSFrameSender(codec string, senderIndex, senderSlot uint16, instance uint32) *SFrameSender {
	return &SFrameSender{Codec: codec, SenderIndex: senderIndex, SenderSlot: senderSlot, Instance: instance & 0xffffff,
		counters: map[uint64]uint64{}, exhausted: map[uint64]bool{}, keys: sframeKeyCache{}}
}

// Protect encrypts one encoded frame under the epoch's base key with the next counter.
func (sender *SFrameSender) Protect(epoch uint64, baseKey, frame []byte) ([]byte, error) {
	prefix, err := SFrameClearPrefixLength(sender.Codec, frame)
	if err != nil {
		return nil, err
	}
	if len(baseKey) != SFrameKeyBytes {
		return nil, errors.New("sframe: base key must be 16 bytes")
	}
	kid := SFrameKID(sender.SenderSlot, sender.Instance, sender.SenderIndex, epoch)
	sender.mu.Lock()
	if sender.exhausted[kid] {
		sender.mu.Unlock()
		return nil, ErrSFrameExhausted
	}
	ctr := sender.counters[kid]
	if ctr == ^uint64(0) {
		sender.exhausted[kid] = true
	} else {
		sender.counters[kid] = ctr + 1
	}
	aead, salt, err := sender.keys.get(kid, baseKey)
	sender.mu.Unlock()
	if err != nil {
		return nil, err
	}
	header := EncodeSFrameHeader(kid, ctr)
	clear := frame[:prefix]
	out := append(append([]byte{}, clear...), header...)
	return aead.Seal(out, sframeNonce(salt, ctr), frame[prefix:], append(append([]byte{}, header...), clear...)), nil
}

type replayWindow struct {
	highest uint64
	seen    map[uint64]bool
	started bool
	// floor (when hasFloor) is the tombstone a revived KID came back with: every counter at or
	// below it is refused.
	floor    uint64
	hasFloor bool
}

// accept records ctr and reports whether it is new and within the window.
func (window *replayWindow) accept(ctr uint64) error {
	if window.hasFloor && ctr <= window.floor {
		return ErrSFrameReplay
	}
	if !window.started {
		window.started, window.highest, window.seen = true, ctr, map[uint64]bool{ctr: true}
		return nil
	}
	if ctr+SFrameReplayWindow <= window.highest || window.seen[ctr] {
		return ErrSFrameReplay
	}
	window.seen[ctr] = true
	if ctr > window.highest {
		window.highest = ctr
		for old := range window.seen {
			if old+SFrameReplayWindow <= window.highest {
				delete(window.seen, old)
			}
		}
	}
	return nil
}

// top is what a tombstone keeps: the highest authenticated counter (or the floor).
func (window *replayWindow) top() uint64 {
	if window.started && (!window.hasFloor || window.highest > window.floor) {
		return window.highest
	}
	return window.floor
}

// Receiver bounds (section 7.5). SFrameReceiverMaxKIDs live KIDs keep state (derived key and
// replay window), created only after a frame of the KID authenticates; beyond, the least recently
// used KID is evicted into a tombstone (KID -> highest authenticated CTR) so it cannot be replayed
// below it. A new KID is refused (ErrSFrameKIDLimit, code kid_limit) only when
// SFrameReceiverMaxTombstones tombstones are held. A receiver remembers the last
// SFrameReceiverRemovedEpochs removed or replaced epochs (older ones fall below a floor) and never
// installs one again.
const (
	SFrameReceiverMaxKIDs       = 256
	SFrameReceiverMaxTombstones = 4096
	SFrameReceiverRemovedEpochs = 64
)

// receiverKID is what a receiver keeps per KID once a frame of it authenticated.
type receiverKID struct {
	baseKey  []byte
	aead     cipher.AEAD
	salt     []byte
	window   replayWindow
	lastUsed uint64
}

// SFrameReceiver decrypts the frames of one inbound track or receive slot (rotating speakers
// included): base keys by epoch (one per low 8 bits), and per KID a derived key and a replay
// window. Forged frames with arbitrary KIDs cost CPU, never memory; removing or replacing an epoch
// drops its KIDs and tombstones and the epoch is never installed again, so a dropped replay window
// is never reopened (a new session uses a new receiver; a reconnect within the session keeps it:
// one receiver per session key context and codec, SFrameSessionReceivers). It is safe for
// concurrent use.
type SFrameReceiver struct {
	mu            sync.Mutex
	Codec         string
	MaxKIDs       int
	MaxTombstones int
	epochs        map[uint8]sframeEpoch
	kids          map[uint64]*receiverKID
	tombstones    map[uint64]uint64
	removed       []uint64
	removedFloor  uint64
	hasFloor      bool
	clock         uint64
}

type sframeEpoch struct {
	epoch   uint64
	baseKey []byte
}

func NewSFrameReceiver(codec string) *SFrameReceiver {
	return &SFrameReceiver{Codec: codec, MaxKIDs: SFrameReceiverMaxKIDs, MaxTombstones: SFrameReceiverMaxTombstones,
		epochs: map[uint8]sframeEpoch{}, kids: map[uint64]*receiverKID{}, tombstones: map[uint64]uint64{}}
}

// KIDCount is the number of live KIDs with state (for tests and metrics).
func (receiver *SFrameReceiver) KIDCount() int {
	receiver.mu.Lock()
	defer receiver.mu.Unlock()
	return len(receiver.kids)
}

// TombstoneCount is the number of tombstones of evicted KIDs (for tests and metrics).
func (receiver *SFrameReceiver) TombstoneCount() int {
	receiver.mu.Lock()
	defer receiver.mu.Unlock()
	return len(receiver.tombstones)
}

// SetEpoch installs an epoch's base key. Installing the epoch already held (same epoch, same
// key) changes nothing; an older epoch with the same low 8 bits is replaced (and remembered as
// removed). An epoch this receiver removed or replaced, or older than the one it holds for those
// low bits, is ignored.
func (receiver *SFrameReceiver) SetEpoch(epoch uint64, baseKey []byte) {
	receiver.mu.Lock()
	defer receiver.mu.Unlock()
	if receiver.wasRemovedLocked(epoch) {
		return
	}
	current, held := receiver.epochs[uint8(epoch)]
	if held && current.epoch > epoch {
		return
	}
	if held && current.epoch == epoch && hmac.Equal(current.baseKey, baseKey) {
		return
	}
	receiver.epochs[uint8(epoch)] = sframeEpoch{epoch: epoch, baseKey: append([]byte{}, baseKey...)}
	if held && current.epoch != epoch {
		receiver.markRemovedLocked(current.epoch)
		receiver.dropKIDsLocked(uint8(epoch))
	}
}

// RemoveEpoch drops an epoch's key and its KIDs' state (after the previous-epoch grace); the
// epoch is never installed again.
func (receiver *SFrameReceiver) RemoveEpoch(epoch uint64) {
	receiver.mu.Lock()
	defer receiver.mu.Unlock()
	if current, ok := receiver.epochs[uint8(epoch)]; ok && current.epoch == epoch {
		delete(receiver.epochs, uint8(epoch))
		receiver.dropKIDsLocked(uint8(epoch))
		receiver.markRemovedLocked(epoch)
	}
}

func (receiver *SFrameReceiver) wasRemovedLocked(epoch uint64) bool {
	if receiver.hasFloor && epoch <= receiver.removedFloor {
		return true
	}
	for _, removed := range receiver.removed {
		if removed == epoch {
			return true
		}
	}
	return false
}

func (receiver *SFrameReceiver) markRemovedLocked(epoch uint64) {
	for _, removed := range receiver.removed {
		if removed == epoch {
			return
		}
	}
	receiver.removed = append(receiver.removed, epoch)
	if len(receiver.removed) > SFrameReceiverRemovedEpochs {
		oldest := receiver.removed[0]
		receiver.removed = append([]uint64{}, receiver.removed[1:]...)
		if !receiver.hasFloor || oldest > receiver.removedFloor {
			receiver.removedFloor, receiver.hasFloor = oldest, true
		}
	}
}

func (receiver *SFrameReceiver) dropKIDsLocked(bits uint8) {
	for kid := range receiver.kids {
		if uint8(kid) == bits {
			delete(receiver.kids, kid)
		}
	}
	for kid := range receiver.tombstones {
		if uint8(kid) == bits {
			delete(receiver.tombstones, kid)
		}
	}
}

// Unprotect decrypts one protected frame. A KID's state (derived key, replay window) is created
// and its window moved only after authentication, so forged frames change nothing.
func (receiver *SFrameReceiver) Unprotect(protected []byte) ([]byte, uint64, uint64, error) {
	prefix, err := SFrameClearPrefixLength(receiver.Codec, protected)
	if err != nil {
		return nil, 0, 0, err
	}
	kid, ctr, headerLength, err := DecodeSFrameHeader(protected[prefix:])
	if err != nil {
		return nil, 0, 0, err
	}
	receiver.mu.Lock()
	defer receiver.mu.Unlock()
	epoch, ok := receiver.epochs[uint8(kid)]
	if !ok {
		return nil, kid, ctr, ErrSFrameNoKey
	}
	body := protected[prefix+headerLength:]
	if len(body) < SFrameTagBytes {
		return nil, kid, ctr, ErrSFrameAuthentication
	}
	state := receiver.kids[kid]
	var aead cipher.AEAD
	var salt []byte
	if state != nil && hmac.Equal(state.baseKey, epoch.baseKey) {
		aead, salt = state.aead, state.salt
	} else {
		// Derived without being kept until the frame authenticates.
		key, derivedSalt := DeriveSFrameKeySalt(kid, epoch.baseKey)
		if aead, err = sframeAEAD(key); err != nil {
			return nil, kid, ctr, err
		}
		salt = derivedSalt
	}
	header := protected[prefix : prefix+headerLength]
	plaintext, err := aead.Open(nil, sframeNonce(salt, ctr), body, append(append([]byte{}, header...), protected[:prefix]...))
	if err != nil {
		return nil, kid, ctr, ErrSFrameAuthentication
	}
	if state == nil {
		tombstone, revived := receiver.tombstones[kid]
		if revived && ctr <= tombstone {
			return nil, kid, ctr, ErrSFrameReplay
		}
		maxKIDs, maxTombstones := receiver.MaxKIDs, receiver.MaxTombstones
		if maxKIDs <= 0 {
			maxKIDs = SFrameReceiverMaxKIDs
		}
		if maxTombstones <= 0 {
			maxTombstones = SFrameReceiverMaxTombstones
		}
		if len(receiver.kids) >= maxKIDs {
			held := len(receiver.tombstones)
			if revived {
				held-- // reviving frees its own tombstone
			}
			if held >= maxTombstones {
				return nil, kid, ctr, ErrSFrameKIDLimit
			}
			var lruKID uint64
			var lru *receiverKID
			for candidate, entry := range receiver.kids {
				if lru == nil || entry.lastUsed < lru.lastUsed {
					lruKID, lru = candidate, entry
				}
			}
			delete(receiver.kids, lruKID)
			receiver.tombstones[lruKID] = lru.window.top()
		}
		delete(receiver.tombstones, kid)
		state = &receiverKID{window: replayWindow{floor: tombstone, hasFloor: revived}}
		receiver.kids[kid] = state
	}
	state.baseKey, state.aead, state.salt = epoch.baseKey, aead, salt
	if err := state.window.accept(ctr); err != nil {
		return nil, kid, ctr, err
	}
	receiver.clock++
	state.lastUsed = receiver.clock
	return append(append([]byte{}, protected[:prefix]...), plaintext...), kid, ctr, nil
}

// SFrameSessionReceivers is the SFrame receive state of one session key context (section 7.5,
// S40): one bounded SFrameReceiver per codec, shared by every receive slot and connection of the
// session and kept across reconnects.
//
// Receiver state belongs to the session's key context, not to a connection. KIDs are unique per
// sender and epoch, so one receiver per codec serves every slot; a receiver made per connection
// would start with empty replay windows after a reconnect that an untrusted SFU can force, and
// accept again every frame of the current epoch. Owners: the key manager (Go server participants),
// the session object (agents).
//
//   - Create it when the session's key context starts (joining a session with a new key provider
//     instance), install and remove epochs through it, and hand Receiver(codec) to every receive
//     slot of every connection of that session, the ones opened after a reconnect included.
//   - Drop it only when the session ends for this client or the key context changes (a new key
//     provider instance, leaving the session); the next session uses a new one.
//   - Reinstalling the epochs held after a reconnect (a key document fetched again) changes
//     nothing, and an epoch removed before the reconnect stays removed (vectors "reconnect").
//
// It is safe for concurrent use.
type SFrameSessionReceivers struct {
	SessionID string
	receivers map[string]*SFrameReceiver
}

// NewSFrameSessionReceivers returns the receivers of one session key context, bounded to
// maxKIDs and maxTombstones (zero or less: the contract's bounds).
func NewSFrameSessionReceivers(sessionID string, maxKIDs, maxTombstones int) *SFrameSessionReceivers {
	receivers := map[string]*SFrameReceiver{}
	for _, codec := range []string{SFrameCodecOpus, SFrameCodecVP8} {
		receiver := NewSFrameReceiver(codec)
		if maxKIDs > 0 {
			receiver.MaxKIDs = maxKIDs
		}
		if maxTombstones > 0 {
			receiver.MaxTombstones = maxTombstones
		}
		receivers[codec] = receiver
	}
	return &SFrameSessionReceivers{SessionID: sessionID, receivers: receivers}
}

// Receiver is the receiver every slot of this session uses for codec (the same one on every
// call); nil for a codec beam-sframe-v1 does not allow.
func (session *SFrameSessionReceivers) Receiver(codec string) *SFrameReceiver {
	return session.receivers[codec]
}

// SetEpoch installs an epoch's key in every codec's receiver (SFrameReceiver.SetEpoch).
func (session *SFrameSessionReceivers) SetEpoch(epoch uint64, baseKey []byte) {
	for _, receiver := range session.receivers {
		receiver.SetEpoch(epoch, baseKey)
	}
}

// RemoveEpoch removes an epoch from every codec's receiver; it is never installed again in this
// session.
func (session *SFrameSessionReceivers) RemoveEpoch(epoch uint64) {
	for _, receiver := range session.receivers {
		receiver.RemoveEpoch(epoch)
	}
}

// Unprotect decrypts one frame of codec with the session's receiver for it.
func (session *SFrameSessionReceivers) Unprotect(codec string, protected []byte) ([]byte, uint64, uint64, error) {
	receiver := session.receivers[codec]
	if receiver == nil {
		return nil, 0, 0, ErrSFrameCodec
	}
	return receiver.Unprotect(protected)
}
