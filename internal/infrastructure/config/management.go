package config

import (
	"fmt"
	"net"
	"strings"
)

// Management contains private HTTP settings supplied by the orchestrator.
type Management struct {
	Address string
	Token   string
}

// LoadManagement restricts this initial HTTP endpoint to the local machine.
func LoadManagement(get func(string) string) (Management, error) {
	cfg := Management{Address: get("LOG_SERVICE_HTTP_ADDRESS"), Token: get("LOG_SERVICE_API_TOKEN")}
	if cfg.Address == "" {
		cfg.Address = "127.0.0.1:3010"
	}
	host, port, err := net.SplitHostPort(cfg.Address)
	ip := net.ParseIP(host)
	if err != nil || port == "" || (host != "localhost" && (ip == nil || !ip.IsLoopback())) {
		return cfg, fmt.Errorf("LOG_SERVICE_HTTP_ADDRESS must use a loopback address and port")
	}
	if len(cfg.Token) < 32 || strings.ContainsAny(cfg.Token, " \t\r\n") {
		return cfg, fmt.Errorf("LOG_SERVICE_API_TOKEN must contain at least 32 characters without whitespace")
	}
	return cfg, nil
}
