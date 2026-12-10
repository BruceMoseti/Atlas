package worker

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BruceMoseti/Atlas/internal/types"
	pb "github.com/BruceMoseti/Atlas/proto/atlaspb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestOverlappingRejectionsShareOneRegistration(t *testing.T) {
	for _, generation := range []int64{2, 1} {
		t.Run(fmt.Sprintf("recovery-generation-%d", generation), func(t *testing.T) {
			client := &overlappingRejectionsClient{
				recoveryGeneration: generation,
				heartbeatInFlight:  make(chan struct{}),
				acquireResumed:     make(chan struct{}),
				heartbeatResumed:   make(chan struct{}),
			}
			w, err := New(client, Config{
				WorkerID: "worker-1",
				Capacity: types.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
			})
			if err != nil {
				t.Fatal(err)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- w.Run(ctx) }()

			select {
			case <-client.heartbeatResumed:
			case <-ctx.Done():
				t.Fatal("heartbeat did not resume after the overlapping rejections")
			}
			cancel()
			if err := <-done; err != nil {
				t.Fatalf("worker: %v", err)
			}

			if got := client.registrations.Load(); got != 2 {
				t.Errorf("RegisterWorker calls = %d, want startup plus one recovery", got)
			}
			if client.acquireGeneration != generation || client.heartbeatGeneration != generation {
				t.Errorf("resumed with acquire generation %d and heartbeat generation %d, want both %d",
					client.acquireGeneration, client.heartbeatGeneration, generation)
			}
		})
	}
}

type overlappingRejectionsClient struct {
	pb.WorkerServiceClient
	recoveryGeneration int64
	registrations      atomic.Int32

	heartbeatInFlight   chan struct{}
	acquireResumed      chan struct{}
	heartbeatResumed    chan struct{}
	acquireCalls        int
	heartbeatCalls      int
	acquireGeneration   int64
	heartbeatGeneration int64
}

func (c *overlappingRejectionsClient) RegisterWorker(context.Context, *pb.RegisterWorkerRequest, ...grpc.CallOption) (*pb.RegisterWorkerResponse, error) {
	generation := c.recoveryGeneration
	if c.registrations.Add(1) == 1 {
		generation = 1
	}
	return &pb.RegisterWorkerResponse{
		Generation: generation, HeartbeatIntervalMillis: 1, LeaseRenewIntervalMillis: 60_000,
	}, nil
}

func (c *overlappingRejectionsClient) AcquireJob(ctx context.Context, req *pb.AcquireJobRequest, _ ...grpc.CallOption) (*pb.AcquireJobResponse, error) {
	c.acquireCalls++
	if c.acquireCalls == 1 {
		select {
		case <-c.heartbeatInFlight:
			return nil, status.Error(codes.FailedPrecondition, "worker session rejected")
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	c.acquireGeneration = req.Generation
	close(c.acquireResumed)
	<-ctx.Done()
	return nil, ctx.Err()
}

func (c *overlappingRejectionsClient) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest, _ ...grpc.CallOption) (*pb.HeartbeatResponse, error) {
	c.heartbeatCalls++
	if c.heartbeatCalls == 1 {
		// Deliver this rejection only after the poller's recovery has succeeded.
		close(c.heartbeatInFlight)
		select {
		case <-c.acquireResumed:
			return &pb.HeartbeatResponse{MustReregister: true}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if c.heartbeatCalls == 2 {
		c.heartbeatGeneration = req.Generation
		close(c.heartbeatResumed)
	}
	<-ctx.Done()
	return nil, ctx.Err()
}
