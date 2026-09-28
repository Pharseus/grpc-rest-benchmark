package client

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type AIRESTClient struct {
	baseURL    string
	httpClient *http.Client
}

func NewAIRESTClient(baseURL string) *AIRESTClient {
	// Normalize baseURL
	baseURL = strings.TrimRight(baseURL, "/")

	transport := &http.Transport{
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 100,
		IdleConnTimeout:     90 * time.Second,
	}

	return &AIRESTClient{
		baseURL: baseURL,
		httpClient: &http.Client{
			Transport: transport,
			Timeout:   120 * time.Second,
		},
	}
}

// ForwardPredict streams the incoming multipart request body directly to the AI Service
func (c *AIRESTClient) ForwardPredict(ctx context.Context, contentType string, body io.Reader, contentLength int64) (*http.Response, error) {
	targetURL := fmt.Sprintf("%s/predict", c.baseURL)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, body)
	if err != nil {
		return nil, fmt.Errorf("failed to create upstream request: %w", err)
	}

	req.Header.Set("Content-Type", contentType)
	if contentLength > 0 {
		req.ContentLength = contentLength
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("upstream AI service call failed: %w", err)
	}

	return resp, nil
}

// CheckReady checks if the downstream AI Service is ready
func (c *AIRESTClient) CheckReady(ctx context.Context) (bool, error) {
	targetURL := fmt.Sprintf("%s/ready", c.baseURL)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return false, err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()

	return resp.StatusCode == http.StatusOK, nil
}
