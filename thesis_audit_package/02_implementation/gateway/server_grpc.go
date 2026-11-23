package grpc

import (
	"context"
	"fmt"
	"log"
	"net"

	"gateway/internal/client"
	pb "gateway/proto/prediction"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const maxMessageSize = 100 * 1024 * 1024 // 100 MB

type Server struct {
	pb.UnimplementedPredictionServiceServer
	port       int
	aiClient   *client.AIGRPCClient
	grpcServer *grpc.Server
}

func NewServer(port int, aiClient *client.AIGRPCClient) *Server {
	opts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(maxMessageSize),
		grpc.MaxSendMsgSize(maxMessageSize),
	}

	grpcServer := grpc.NewServer(opts...)
	s := &Server{
		port:       port,
		aiClient:   aiClient,
		grpcServer: grpcServer,
	}

	pb.RegisterPredictionServiceServer(grpcServer, s)
	return s
}

func (s *Server) Predict(ctx context.Context, req *pb.PredictionRequest) (*pb.PredictionResponse, error) {
	if req == nil || len(req.Images) == 0 {
		return nil, status.Error(codes.InvalidArgument, "no images provided in request")
	}

	// Forward directly to downstream AI gRPC service
	resp, err := s.aiClient.Predict(ctx, req)
	if err != nil {
		log.Printf("[gRPC Gateway] Error forwarding to AI Service: %v", err)
		return nil, err
	}

	return resp, nil
}

func (s *Server) Start() error {
	addr := fmt.Sprintf(":%d", s.port)
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", addr, err)
	}

	log.Printf("[gRPC Gateway] Listening on %s (HTTP/2 + Protobuf)", addr)
	if err := s.grpcServer.Serve(lis); err != nil {
		return fmt.Errorf("gRPC server failed: %w", err)
	}
	return nil
}

func (s *Server) GracefulStop() {
	s.grpcServer.GracefulStop()
}
