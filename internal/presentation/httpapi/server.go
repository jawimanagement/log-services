package httpapi

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/jawimanagement/log-services/internal/application/management"
)

// Serve owns bounded HTTP requests, periodic database heartbeats and graceful process shutdown.
func Serve(ctx context.Context, address string, handler http.Handler, app *management.Service, logger *slog.Logger) error {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return errors.New("cannot bind service management address")
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 25 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 8192}
	serving := make(chan error, 1)
	go func() { serving <- server.Serve(listener) }()
	logger.Info("management_listening", "address", address)
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	var serveErr error
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case serveErr = <-serving:
			break loop
		case <-ticker.C:
			beatCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			if err := app.Beat(beatCtx, false); err != nil {
				logger.Error("heartbeat_failed", "error", err.Error())
			}
			cancel()
		}
	}
	drain, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := server.Shutdown(drain); err != nil {
		_ = server.Close()
		return err
	}
	if err := app.Beat(drain, true); err != nil {
		logger.Error("stopping_heartbeat_failed", "error", err.Error())
	}
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		return errors.New("service management listener failed")
	}
	return nil
}
