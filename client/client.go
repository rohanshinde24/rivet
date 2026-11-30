// Package client provides deadline-bounded routing over a fixed Rivet group.
// Callers retain each write's identity across retries and issue sequences serially.
package client

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	pb "github.com/rohanshinde24/rivet/api/rivet/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type Client struct {
	conns     []*grpc.ClientConn
	peers     []pb.KVClient
	preferred atomic.Uint64
}

func New(addresses []string) (*Client, error) {
	if len(addresses) == 0 {
		return nil, errors.New("at least one node address is required")
	}
	c := &Client{}
	for _, addr := range addresses {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(2<<20), grpc.MaxCallSendMsgSize(2<<20)))
		if err != nil {
			c.Close()
			return nil, err
		}
		c.conns = append(c.conns, conn)
		c.peers = append(c.peers, pb.NewKVClient(conn))
	}
	return c, nil
}
func (c *Client) Close() error {
	var err error
	for _, conn := range c.conns {
		err = errors.Join(err, conn.Close())
	}
	return err
}

func invoke[T any](ctx context.Context, c *Client, call func(context.Context, pb.KVClient) (T, error)) (T, error) {
	var zero T
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
	}
	idx := int(c.preferred.Load() % uint64(len(c.peers)))
	for attempt := 0; attempt < 512; attempt++ {
		if ctx.Err() != nil {
			return zero, status.FromContextError(ctx.Err()).Err()
		}
		// Per-attempt bounds let a dead/stale endpoint yield to another voter.
		attemptCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		res, err := call(attemptCtx, c.peers[idx])
		cancel()
		if err == nil {
			c.preferred.Store(uint64(idx))
			return res, nil
		}
		retry := false
		switch status.Code(err) {
		case codes.Unavailable, codes.DeadlineExceeded:
			retry = true
		case codes.FailedPrecondition, codes.ResourceExhausted:
			for _, d := range status.Convert(err).Details() {
				if detail, ok := d.(*pb.ErrorDetail); ok && (detail.Reason == "NOT_LEADER" || detail.Reason == "REQUEST_QUEUE_FULL" || detail.Reason == "PROPOSAL_BACKLOG_FULL") {
					retry = true
				}
			}
		}
		if !retry {
			return zero, err
		}
		idx = (idx + 1) % len(c.peers)
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return zero, status.FromContextError(ctx.Err()).Err()
		case <-timer.C:
		}
	}
	return zero, status.Error(codes.Unavailable, "routing attempt limit reached; write outcome may be unknown")
}

func (c *Client) Get(ctx context.Context, key []byte) (*pb.GetResponse, error) {
	return invoke(ctx, c, func(ctx context.Context, p pb.KVClient) (*pb.GetResponse, error) {
		return p.Get(ctx, &pb.GetRequest{Key: key})
	})
}
func (c *Client) Put(ctx context.Context, key, value []byte, id *pb.RequestIdentity) (*pb.WriteResponse, error) {
	return invoke(ctx, c, func(ctx context.Context, p pb.KVClient) (*pb.WriteResponse, error) {
		return p.Put(ctx, &pb.PutRequest{Key: key, Value: value, Identity: id})
	})
}
func (c *Client) Delete(ctx context.Context, key []byte, id *pb.RequestIdentity) (*pb.WriteResponse, error) {
	return invoke(ctx, c, func(ctx context.Context, p pb.KVClient) (*pb.WriteResponse, error) {
		return p.Delete(ctx, &pb.DeleteRequest{Key: key, Identity: id})
	})
}
