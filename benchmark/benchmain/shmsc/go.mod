module google.golang.org/grpc/benchmark/benchmain/shmsc

go 1.26.0

// benchmain over the out-of-tree shmsc shared-memory transport plugin. A
// nested module so that the root module never depends on the plugin (which
// has its own go.mod). It imports the benchmark body from
// benchmark/benchmain/internal/harness: Go's internal rule is by import path,
// and this module's path is under benchmark/benchmain/.
replace google.golang.org/grpc => ../../..

replace google.golang.org/grpc/plugin/shmsc => ../../../plugin/shmsc

require (
	google.golang.org/grpc v1.80.0
	google.golang.org/grpc/plugin/shmsc v0.0.0-00010101000000-000000000000
)

require (
	golang.org/x/net v0.60.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	golang.org/x/text v0.42.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260921155816-b14227669459 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)
