package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"gateway/internal/client"
)

type Server struct {
	httpServer *http.Server
	aiClient   *client.AIRESTClient
}

func NewServer(port int, aiClient *client.AIRESTClient) *Server {
	mux := http.NewServeMux()
	s := &Server{
		aiClient: aiClient,
	}

	mux.HandleFunc("/health", s.handleHealth)
	mux.HandleFunc("/ready", s.handleReady)
	mux.HandleFunc("/predict", s.handlePredict)

	s.httpServer = &http.Server{
		Addr:         fmt.Sprintf(":%d", port),
		Handler:      mux,
		ReadTimeout:  120 * time.Second,
		WriteTimeout: 120 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	return s
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	ready, err := s.aiClient.CheckReady(ctx)
	w.Header().Set("Content-Type", "application/json")
	if err != nil || !ready {
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"status": "unavailable",
			"error":  "AI service is not ready",
		})
		return
	}

	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ready"})
}

func (s *Server) handlePredict(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	contentType := r.Header.Get("Content-Type")
	if !strings.HasPrefix(contentType, "multipart/form-data") {
		http.Error(w, "Content-Type must be multipart/form-data", http.StatusBadRequest)
		return
	}

	// Forward body directly to AI Service
	upstreamResp, err := s.aiClient.ForwardPredict(r.Context(), contentType, r.Body, r.ContentLength)
	if err != nil {
		log.Printf("[REST Gateway] Error forwarding to AI Service: %v", err)
		http.Error(w, fmt.Sprintf("Failed to communicate with AI Service: %v", err), http.StatusBadGateway)
		return
	}
	defer upstreamResp.Body.Close()

	// Mirror response headers and status
	for k, vv := range upstreamResp.Header {
		for _, v := range vv {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(upstreamResp.StatusCode)

	// Stream upstream response back to client
	_, err = io.Copy(w, upstreamResp.Body)
	if err != nil {
		log.Printf("[REST Gateway] Error streaming response to client: %v", err)
	}
}

func (s *Server) Start() error {
	log.Printf("[REST Gateway] Listening on %s (HTTP/1.1)", s.httpServer.Addr)
	if err := s.httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func (s *Server) Shutdown(ctx context.Context) error {
	return s.httpServer.Shutdown(ctx)
}
