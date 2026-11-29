package peerhttp

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"
)

// limitedListener bounds open sockets, including connections that have not sent complete headers.
type limitedListener struct {
	net.Listener
	slots chan struct{}
	done  chan struct{}
	once  sync.Once
}

// Accept waits for a bounded connection slot and exits cleanly when shutdown closes the listener.
func (l *limitedListener) Accept() (net.Conn, error) {
	select {
	case l.slots <- struct{}{}:
	case <-l.done:
		return nil, net.ErrClosed
	}
	conn, err := l.Listener.Accept()
	if err != nil {
		<-l.slots
		return nil, err
	}
	return &limitedConn{Conn: conn, release: func() { <-l.slots }}, nil
}

// Close releases blocked admission and the underlying listener exactly once.
func (l *limitedListener) Close() error {
	var err error
	l.once.Do(func() { close(l.done); err = l.Listener.Close() })
	return err
}

// limitedConn returns its socket slot once even when shutdown and request handling both close it.
type limitedConn struct {
	net.Conn
	once    sync.Once
	release func()
}

// Close closes the socket and releases admission once.
func (c *limitedConn) Close() error { err := c.Conn.Close(); c.once.Do(c.release); return err }

// Serve owns the peer-only listener, optional native TLS, bounded requests and graceful cancellation.
func Serve(ctx context.Context, address, certificate, key string, handler http.Handler) error {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return errors.New("cannot bind peer listener")
	}
	return serveListener(ctx, listener, certificate, key, handler)
}

// serveListener keeps transport lifecycle independently testable using a caller-provided ephemeral socket.
func serveListener(ctx context.Context, listener net.Listener, certificate, key string, handler http.Handler) error {
	bounded := &limitedListener{Listener: listener, slots: make(chan struct{}, 64), done: make(chan struct{})}
	defer bounded.Close()
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 12 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 8192,
		TLSConfig: &tls.Config{MinVersion: tls.VersionTLS12}, BaseContext: func(net.Listener) context.Context { return ctx }}
	serving := make(chan error, 1)
	go func() {
		if certificate != "" {
			serving <- server.ServeTLS(bounded, certificate, key)
		} else {
			serving <- server.Serve(bounded)
		}
	}()
	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-serving:
	}
	drain, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := server.Shutdown(drain); err != nil {
		_ = server.Close()
		return errors.New("peer listener failed to drain")
	}
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		return errors.New("peer listener failed")
	}
	return nil
}
