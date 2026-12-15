package mediacontracts

import (
	"errors"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

// Recordings in node details and Core-issued bucket access (docs/media-delivery.md sections 6.4,
// 9.5, decisions D-C4 and D-C5). Mirrors nodeRecordingSchema and bucketAccessSchema of src/wire.ts.

// RecordingBucketPrefixPattern is media/<project_id>/<session_id>/<recording_id>/.
var RecordingBucketPrefixPattern = regexp.MustCompile(`^media/[A-Za-z0-9_-]{1,64}/[A-Za-z0-9_-]{1,64}/mrec_[0-9a-z]{26}/$`)

var (
	recordingIDPattern   = regexp.MustCompile(`^mrec_[0-9a-z]{26}$`)
	bucketNamePattern    = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)
	bucketRegionPattern  = regexp.MustCompile(`^[a-z0-9-]{1,64}$`)
	bucketKeyPattern     = regexp.MustCompile(`^media/[A-Za-z0-9_./-]{1,1000}$`)
	headerNamePattern    = regexp.MustCompile(`^[A-Za-z0-9-]{1,64}$`)
	recordingNodePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
)

// BucketGrantPrefixPattern is what a grant may cover: a recording's prefix (vod package, reads) or
// one generation's prefix <recording prefix>g<generation>/ (recording writer, writes).
var BucketGrantPrefixPattern = regexp.MustCompile(`^media/[A-Za-z0-9_-]{1,64}/[A-Za-z0-9_-]{1,64}/mrec_[0-9a-z]{26}/(g([1-9]|[1-5][0-9]|6[0-4])/)?$`)

// BucketGrantFor is the least-privilege grant of a node (S33): a recording writer gets PUT on its
// generation's prefix only, a vod package GET on the recording's prefix only.
func BucketGrantFor(recording NodeRecording, vod bool) (string, []string) {
	if vod {
		return recording.BucketPrefix, []string{"GET"}
	}
	return RecordingGenerationPrefix(recording.BucketPrefix, recording.RecordingGeneration()), []string{"PUT"}
}

// ErrNodeRecording and ErrBucketAccess report details that break the recording rules.
var (
	ErrNodeRecording = errors.New("mediacontracts: invalid node recording")
	ErrBucketAccess  = errors.New("mediacontracts: invalid bucket_access")
)

// RecordingGenerationPrefix is where packager generation g of a recording writes:
// <bucket_prefix>g<generation>/ (generation 1 included).
func RecordingGenerationPrefix(bucketPrefix string, generation int64) string {
	return bucketPrefix + "g" + strconv.FormatInt(generation, 10) + "/"
}

// RecordingGeneration is the generation a recording package node writes (nil Generation: 1).
func (recording NodeRecording) RecordingGeneration() int64 {
	if recording.Generation == nil {
		return 1
	}
	return *recording.Generation
}

// ValidateNodeRecording checks the shape rules of a node recording; vod tells whether the node
// is a vod package (generations required, no generation) or a recording writer (no generations).
func ValidateNodeRecording(recording NodeRecording, vod bool) error {
	if !recordingIDPattern.MatchString(recording.RecordingID) || !RecordingBucketPrefixPattern.MatchString(recording.BucketPrefix) ||
		!strings.HasSuffix(recording.BucketPrefix, "/"+recording.RecordingID+"/") {
		return ErrNodeRecording
	}
	inRange := func(value *int64) bool { return value == nil || (*value >= 1 && *value <= RecordingMaxGenerations) }
	if !inRange(recording.Generation) || !inRange(recording.Generations) {
		return ErrNodeRecording
	}
	if vod != (recording.Generations != nil) || (vod && recording.Generation != nil) {
		return ErrNodeRecording
	}
	return nil
}

// ValidateBucketAccess checks the shape of a bucket_access grant: a grant prefix, unique methods
// among PUT and GET, exactly one of signer and credential, https URLs, field length bounds and a
// positive expiry. Whether it is the node's grant is CheckNodeBucketAccess; whether it outlives the
// node's lease is the Worker's check (it knows the lease).
func ValidateBucketAccess(access BucketAccess) error {
	if !BucketGrantPrefixPattern.MatchString(access.Prefix) || (access.Signer == nil) == (access.Credential == nil) ||
		len(access.Methods) < 1 || len(access.Methods) > 2 {
		return ErrBucketAccess
	}
	seen := map[string]bool{}
	for _, method := range access.Methods {
		if (method != "PUT" && method != "GET") || seen[method] {
			return ErrBucketAccess
		}
		seen[method] = true
	}
	if signer := access.Signer; signer != nil {
		if !httpsURL(signer.URL) || signer.Token == "" || len(signer.Token) > 4096 || signer.ExpiresAtMS < 1 {
			return ErrBucketAccess
		}
	}
	if credential := access.Credential; credential != nil {
		if !httpsURL(credential.Endpoint) || !bucketNamePattern.MatchString(credential.Bucket) || !bucketRegionPattern.MatchString(credential.Region) ||
			credential.AccessKeyID == "" || len(credential.AccessKeyID) > 256 || credential.SecretAccessKey == "" || len(credential.SecretAccessKey) > 512 ||
			credential.SessionToken == "" || len(credential.SessionToken) > 8192 || credential.ExpiresAtMS < 1 {
			return ErrBucketAccess
		}
	}
	return nil
}

// CheckNodeBucketAccess checks that a valid grant is exactly the node's least-privilege grant.
func CheckNodeBucketAccess(access BucketAccess, recording NodeRecording, vod bool) error {
	if err := ValidateBucketAccess(access); err != nil {
		return err
	}
	prefix, methods := BucketGrantFor(recording, vod)
	if access.Prefix != prefix || len(access.Methods) != len(methods) || access.Methods[0] != methods[0] {
		return ErrBucketAccess
	}
	return nil
}

// Largest object of each kind a recording writer may PUT (section 6.4).
const (
	BucketMaxSegmentBytes       = 67_108_864 // <rendition>/seg_<msn>.m4s
	BucketMaxInitBytes          = 1_048_576  // <rendition>/init_<v>.mp4
	BucketMaxPlaylistBytes      = 8_388_608  // master.m3u8, <rendition>/playlist.m3u8
	BucketMaxManifestPageBytes  = 1_048_576  // <rendition>/manifest-<k>.json
	BucketMaxRecordingFileBytes = 65_536     // recording.json
	BucketMaxSFrameChunkBytes   = 8_388_608  // tracks/<track_id>/c<n>.sfr (S85): closes at 4 MiB, plus the frame that crossed it
	BucketMaxTimelinePageBytes  = 1_048_576  // timeline/t<n>.json (S85)
	BucketMaxIndexPageBytes     = 1_048_576  // index-<k>.json (S85)
)

var (
	segmentObjectPattern  = regexp.MustCompile(`^seg_[0-9]{1,20}\.m4s$`)
	manifestObjectPattern = regexp.MustCompile(`^manifest-[0-9]{1,6}\.json$`)
	chunkObjectPattern    = regexp.MustCompile(`/tracks/t_[A-Za-z0-9_-]{1,40}/c(0|[1-9][0-9]{0,8})\.sfr$`)
	timelineObjectPattern = regexp.MustCompile(`/timeline/t(0|[1-9][0-9]{0,8})\.json$`)
)

// BucketObjectMaxBytes is the size bound of a recording object by its name; false for a key a
// writer may not put.
func BucketObjectMaxBytes(key string) (int64, bool) {
	name := key[strings.LastIndex(key, "/")+1:]
	switch {
	case segmentObjectPattern.MatchString(name):
		return BucketMaxSegmentBytes, true
	case InitURIPattern.MatchString(name):
		return BucketMaxInitBytes, true
	case name == "master.m3u8" || name == "playlist.m3u8":
		return BucketMaxPlaylistBytes, true
	case manifestObjectPattern.MatchString(name):
		return BucketMaxManifestPageBytes, true
	case name == "recording.json":
		return BucketMaxRecordingFileBytes, true
	case chunkObjectPattern.MatchString(key):
		return BucketMaxSFrameChunkBytes, true
	case timelineObjectPattern.MatchString(key):
		return BucketMaxTimelinePageBytes, true
	case RecordIndexURIPattern.MatchString(name):
		return BucketMaxIndexPageBytes, true
	}
	return 0, false
}

// ValidateBucketSignRequestShape applies bucketSignRequestSchema: a method, a clean media key, a
// content type of 1-256 bytes or null, and a content length that a PUT names (1 byte to the bound
// of its object kind) and a GET leaves null.
func ValidateBucketSignRequestShape(request BucketSignRequest) error {
	if (request.Method != "PUT" && request.Method != "GET") || !bucketKeyPattern.MatchString(request.Key) ||
		strings.Contains(request.Key, "..") || strings.Contains(request.Key, "//") ||
		(request.ContentType != nil && (*request.ContentType == "" || len(*request.ContentType) > 256)) {
		return ErrBucketAccess
	}
	if request.Method == "GET" {
		if request.ContentLength != nil {
			return ErrBucketAccess
		}
		return nil
	}
	limit, ok := BucketObjectMaxBytes(request.Key)
	// No recording object is empty, and a 0-length presign would carry no content-length to enforce.
	if !ok || request.ContentLength == nil || *request.ContentLength < 1 || *request.ContentLength > limit {
		return ErrBucketAccess
	}
	return nil
}

// ValidBucketSignRequest reports what Core's signer checks: a valid request (shape and size) whose
// method the grant lists and whose key lies under the grant's prefix.
func ValidBucketSignRequest(request BucketSignRequest, access BucketAccess) bool {
	if ValidateBucketSignRequestShape(request) != nil {
		return false
	}
	allowed := false
	for _, method := range access.Methods {
		allowed = allowed || method == request.Method
	}
	return allowed && strings.HasPrefix(request.Key, access.Prefix) && len(request.Key) > len(access.Prefix)
}

// ValidBucketSignResponse reports whether a signer's answer is usable: an https URL, at most 16
// headers without CR or LF, and a positive expiry.
func ValidBucketSignResponse(response BucketSignResponse) bool {
	if !httpsURL(response.URL) || response.ExpiresAtMS < 1 || len(response.Headers) > 16 {
		return false
	}
	for name, value := range response.Headers {
		if !headerNamePattern.MatchString(name) || len(value) > 4096 || strings.ContainsAny(value, "\r\n") {
			return false
		}
	}
	return true
}

// ValidateJoinManifestKeys applies the manifest_keys rules of a join response (section 8.2): at
// most RecordingMaxGenerations entries; a live join at most one entry, without generation; a vod
// join every entry with a generation in 1-64, increasing.
func ValidateJoinManifestKeys(join JoinResponse) error {
	if join.HLS == nil {
		return nil
	}
	keys := join.HLS.ManifestKeys
	if len(keys) > RecordingMaxGenerations {
		return ErrManifestKeys
	}
	if join.DeliveryProfile != DeliveryVOD {
		if len(keys) > 1 || (len(keys) == 1 && keys[0].Generation != nil) {
			return ErrManifestKeys
		}
		return nil
	}
	previous := int64(0)
	for _, key := range keys {
		if key.Generation == nil || *key.Generation < 1 || *key.Generation > RecordingMaxGenerations || *key.Generation <= previous {
			return ErrManifestKeys
		}
		previous = *key.Generation
	}
	return nil
}

// ErrManifestKeys reports a join response whose manifest_keys break the live/vod rules.
var ErrManifestKeys = errors.New("mediacontracts: invalid manifest_keys")

// ValidateRecordingFile checks recording.json of one generation.
func ValidateRecordingFile(file RecordingFile) error {
	if file.SchemaVersion != RecordingFileSchema || !recordingIDPattern.MatchString(file.RecordingID) || !manifestSessionPattern.MatchString(file.SessionID) ||
		file.Generation < 1 || file.Generation > RecordingMaxGenerations || !recordingNodePattern.MatchString(file.PackagerNodeID) ||
		file.DurationMS < 0 || file.Bytes < 0 || file.UpdatedAtMS < 0 || len(file.Renditions) > 12 {
		return ErrNodeRecording
	}
	if key, err := DecodeB64URL(file.PackagerNodeKey); err != nil || len(key) != 32 {
		return ErrNodeRecording
	}
	for _, rendition := range file.Renditions {
		if !renditionIDPattern.MatchString(rendition) {
			return ErrNodeRecording
		}
	}
	return nil
}

func httpsURL(value string) bool {
	parsed, err := url.Parse(value)
	return err == nil && parsed.Scheme == "https" && parsed.Host != "" && parsed.User == nil
}
