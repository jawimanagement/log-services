package main

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/jawimanagement/log-services/internal/application/management"
	"github.com/jawimanagement/log-services/internal/infrastructure/config"
	"github.com/jawimanagement/log-services/internal/presentation/httpapi"
	"github.com/jawimanagement/log-services/internal/presentation/peerhttp"
)

// serveListeners supervises separate management/peer boundaries and stops both if either fails.
func serveListeners(ctx context.Context, settings config.Management, peer config.PeerListener, managementHandler, peerHandler http.Handler, app *management.Service, logger *slog.Logger) error {
	if !peer.Enabled {
		return httpapi.Serve(ctx, settings.Address, managementHandler, app, logger)
	}
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan error, 2)
	go func() { results <- httpapi.Serve(run, settings.Address, managementHandler, app, logger) }()
	go func() { results <- peerhttp.Serve(run, peer.Address, peer.CertificateFile, peer.KeyFile, peerHandler) }()
	first := <-results
	cancel()
	second := <-results
	if first != nil {
		return first
	}
	return second
}
