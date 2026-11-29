package config

import (
	"errors"
	"net"
	"strconv"
)

// PeerListener is independent of the loopback-only management address and is disabled by default.
type PeerListener struct {
	ApplyEnabled                      bool
	ForwardEnabled, AllowHTTP         bool
	CloudEnabled, PullEnabled         bool
	SnapshotEnabled                   bool
	Enabled                           bool
	Address, CertificateFile, KeyFile string
}

// LoadPeer requires explicit enablement and an IP/localhost binding; TLS files are an optional pair.
func LoadPeer(get func(string) string) (PeerListener, error) {
	cfg := PeerListener{Address: get("LOG_SERVICE_PEER_HTTP_ADDRESS"), CertificateFile: get("LOG_SERVICE_PEER_TLS_CERT_FILE"), KeyFile: get("LOG_SERVICE_PEER_TLS_KEY_FILE")}
	switch get("LOG_SERVICE_PEER_APPLY_ENABLED") {
	case "", "false":
	case "true":
		cfg.ApplyEnabled = true
	default:
		return cfg, errors.New("LOG_SERVICE_PEER_APPLY_ENABLED must be true or false")
	}
	for name, target := range map[string]*bool{
		"LOG_SERVICE_PEER_FORWARD_ENABLED":  &cfg.ForwardEnabled,
		"LOG_SERVICE_PEER_ALLOW_HTTP":       &cfg.AllowHTTP,
		"LOG_SERVICE_PEER_CLOUD_ENABLED":    &cfg.CloudEnabled,
		"LOG_SERVICE_PEER_PULL_ENABLED":     &cfg.PullEnabled,
		"LOG_SERVICE_PEER_SNAPSHOT_ENABLED": &cfg.SnapshotEnabled,
	} {
		switch get(name) {
		case "", "false":
		case "true":
			*target = true
		default:
			return cfg, errors.New(name + " must be true or false")
		}
	}
	if cfg.SnapshotEnabled && (!cfg.ApplyEnabled || (!cfg.CloudEnabled && !cfg.PullEnabled)) {
		return cfg, errors.New("snapshots require scoring application and a cloud or pull role")
	}
	switch get("LOG_SERVICE_PEER_ENABLED") {
	case "", "false":
		if cfg.CloudEnabled {
			return cfg, errors.New("cloud feeds require the peer listener and incoming application roles")
		}
		return cfg, nil
	case "true":
		cfg.Enabled = true
	default:
		return cfg, errors.New("LOG_SERVICE_PEER_ENABLED must be true or false")
	}
	if cfg.Address == "" {
		cfg.Address = "127.0.0.1:3011"
	}
	host, port, err := net.SplitHostPort(cfg.Address)
	number, portErr := strconv.Atoi(port)
	if err != nil || portErr != nil || number < 1 || number > 65535 || (host != "localhost" && net.ParseIP(host) == nil) {
		return cfg, errors.New("LOG_SERVICE_PEER_HTTP_ADDRESS must contain an IP/localhost and valid port")
	}
	if (cfg.CertificateFile == "") != (cfg.KeyFile == "") {
		return cfg, errors.New("peer TLS certificate and key must be configured together")
	}
	if cfg.CloudEnabled {
		if !cfg.ApplyEnabled {
			return cfg, errors.New("cloud feeds require incoming scoring application")
		}
		ip := net.ParseIP(host)
		if cfg.CertificateFile == "" && host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			return cfg, errors.New("cloud listener requires TLS or a loopback binding behind a TLS proxy")
		}
	}
	return cfg, nil
}
