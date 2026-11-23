package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"gateway/internal/client"
	"gateway/internal/config"
	gatewayGrpc "gateway/internal/grpc"
	gatewayRest "gateway/internal/rest"
)

func main() {
	cfg := config.LoadConfig()
	log.Printf("[Gateway] Starting with config: REST Port=%d, gRPC Port=%d, AI REST=%s, AI gRPC=%s",
		cfg.GatewayRESTPort, cfg.GatewayGRPCPort, cfg.AIRESTAddr, cfg.AIGRPCAddr)

	// 1. Initialize Downstream AI Clients
	aiRESTClient := client.NewAIRESTClient(cfg.AIRESTAddr)
	aiGRPCClient, err := client.NewAIGRPCClient(cfg.AIGRPCAddr)
	if err != nil {
		log.Fatalf("[Gateway] Failed to initialize AI gRPC client: %v", err)
	}
	defer aiGRPCClient.Close()

	// 2. Initialize Servers
	restServer := gatewayRest.NewServer(cfg.GatewayRESTPort, aiRESTClient)
	grpcServer := gatewayGrpc.NewServer(cfg.GatewayGRPCPort, aiGRPCClient)

	// 3. Start REST Server (HTTP/1.1) in background
	go func() {
		if err := restServer.Start(); err != nil {
			log.Fatalf("[Gateway] REST server crashed: %v", err)
		}
	}()

	// 4. Start gRPC Server (HTTP/2) in background
	go func() {
		if err := grpcServer.Start(); err != nil {
			log.Fatalf("[Gateway] gRPC server crashed: %v", err)
		}
	}()

	// 5. Handle Graceful Shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt, syscall.SIGTERM)
	<-quit

	log.Println("[Gateway] Shutting down servers gracefully...")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := restServer.Shutdown(ctx); err != nil {
		log.Printf("[Gateway] REST server shutdown error: %v", err)
	}
	grpcServer.GracefulStop()

	log.Println("[Gateway] Server exited cleanly.")
}
