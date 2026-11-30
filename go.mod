module lumesof

go 1.25.6

require (
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260226221140-a57be14db171
	google.golang.org/grpc v1.79.1
	google.golang.org/protobuf v1.36.11
	software.sslmate.com/src/go-pkcs12 v0.7.4
)

require golang.org/x/sys v0.39.0 // indirect

// Force resolution of the non-existent v0.6.0 to the correct v0.4.0.
// This is required to allow `go mod tidy` to complete successfully.
replace go.uber.org/mock v0.6.0 => go.uber.org/mock v0.4.0

// bb-remote-execution's go-fuse patches are authored against v2.5.1.
replace github.com/hanwen/go-fuse/v2 => github.com/hanwen/go-fuse/v2 v2.5.1
