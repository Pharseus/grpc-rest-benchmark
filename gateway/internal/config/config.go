package config

import (
	"os"
	"strconv"
)

type Config struct {
	GatewayRESTPort int
	GatewayGRPCPort int
	AIRESTAddr      string
	AIGRPCAddr      string
	LogLevel        string
}

func getEnv(key, defaultVal string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultVal
}

func getEnvInt(key string, defaultVal int) int {
	valStr := os.Getenv(key)
	if valStr == "" {
		return defaultVal
	}
	val, err := strconv.Atoi(valStr)
	if err != nil {
		return defaultVal
	}
	return val
}

func LoadConfig() *Config {
	return &Config{
		GatewayRESTPort: getEnvInt("GATEWAY_REST_PORT", 8000),
		GatewayGRPCPort: getEnvInt("GATEWAY_GRPC_PORT", 50050),
		AIRESTAddr:      getEnv("AI_REST_ADDR", "http://ai-service:8001"),
		AIGRPCAddr:      getEnv("AI_GRPC_ADDR", "ai-service:50051"),
		LogLevel:        getEnv("LOG_LEVEL", "INFO"),
	}
}
