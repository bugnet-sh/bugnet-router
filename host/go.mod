module github.com/bugnet-sh/bugnet-router/host

go 1.27

require (
	connectrpc.com/connect v1.21.1
	github.com/bugnet-sh/bugnet-proto v0.1.0
	github.com/bugnet-sh/bugnet-run v0.1.2
	github.com/pelletier/go-toml/v2 v2.2.4
	golang.org/x/net v0.61.0
	golang.org/x/sys v0.49.0
	google.golang.org/protobuf v1.36.12
)

replace github.com/bugnet-sh/bugnet-proto => ../../proto

replace github.com/bugnet-sh/bugnet-run => ../../run
