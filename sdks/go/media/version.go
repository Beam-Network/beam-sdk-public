package media

// SDKVersion is the version this SDK reports as beam-go/<version> in directory joins and
// QoE beacons (spec 8.1).
const SDKVersion = "0.2.0"

// Client platforms of spec 8.1 used by the Go SDKs.
const (
	PlatformServerGo = "server-go"
	SDKName          = "beam-go/" + SDKVersion
)

// DefaultClient is the `client` member of joins and beacons sent by Go server code.
func DefaultClient() JoinClient {
	return JoinClient{SDK: SDKName, Platform: PlatformServerGo}
}
