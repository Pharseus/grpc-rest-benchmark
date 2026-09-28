package client

import (
	"context"
	"fmt"

	pb "gateway/proto/prediction"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const maxMessageSize = 100 * 1024 * 1024 // 100 MB

type AIGRPCClient struct {
	conn   *grpc.ClientConn
	client pb.PredictionServiceClient
}

func NewAIGRPCClient(targetAddr string) (*AIGRPCClient, error) {
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(maxMessageSize),
			grpc.MaxCallSendMsgSize(maxMessageSize),
		),
	}

	conn, err := grpc.NewClient(targetAddr, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to upstream AI gRPC at %s: %w", targetAddr, err)
	}

	client := pb.NewPredictionServiceClient(conn)
	return &AIGRPCClient{
		conn:   conn,
		client: client,
	}, nil
}

func (c *AIGRPCClient) Predict(ctx context.Context, req *pb.PredictionRequest) (*pb.PredictionResponse, error) {
	return c.client.Predict(ctx, req)
}

func (c *AIGRPCClient) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}
