package tracing

import (
	"strings"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"
)

// untracedRPCs are the worker RPCs that belong to no run: polling and the worker's own
// lifecycle. Tracing them would start a trace per long poll and heartbeat.
var untracedRPCs = []string{"/Register", "/Heartbeat", "/PollTask", "/Deregister"}

func traced(info *stats.RPCTagInfo) bool {
	for _, m := range untracedRPCs {
		if strings.HasSuffix(info.FullMethodName, m) {
			return false
		}
	}
	return true
}

// GRPCServerOption traces the server's RPCs, continuing the caller's traceparent (08.01).
func GRPCServerOption() grpc.ServerOption {
	return grpc.StatsHandler(otelgrpc.NewServerHandler(otelgrpc.WithFilter(traced)))
}

// GRPCDialOption traces a client's RPCs and sends the caller's traceparent (08.01).
func GRPCDialOption() grpc.DialOption {
	return grpc.WithStatsHandler(otelgrpc.NewClientHandler(otelgrpc.WithFilter(traced)))
}
