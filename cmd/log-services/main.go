// Command log-services installs the service database and runs its private management process.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jawimanagement/log-services/internal/application/bootstrap"
	"github.com/jawimanagement/log-services/internal/application/integrations"
	"github.com/jawimanagement/log-services/internal/application/management"
	peerconfigapp "github.com/jawimanagement/log-services/internal/application/peerconfig"
	peerapp "github.com/jawimanagement/log-services/internal/application/peersync"
	"github.com/jawimanagement/log-services/internal/domain/service"
	"github.com/jawimanagement/log-services/internal/infrastructure/config"
	"github.com/jawimanagement/log-services/internal/infrastructure/peerclient"
	"github.com/jawimanagement/log-services/internal/infrastructure/postgres"
	"github.com/jawimanagement/log-services/internal/infrastructure/secrets"
	"github.com/jawimanagement/log-services/internal/presentation/httpapi"
	"github.com/jawimanagement/log-services/internal/presentation/peerhttp"
	"github.com/joho/godotenv"
)

var version = "development"

// main binds process signals to the same initialization function used during service startup.
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		slog.New(slog.NewJSONHandler(os.Stderr, nil)).Error("service_failed", "error", err.Error())
		os.Exit(1)
	}
}

// run loads orchestrator settings, installs the database and selects a command or persistent runtime.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("log-services", flag.ContinueOnError)
	flags.SetOutput(stderr)
	envFile := flags.String("env-file", "", "optional environment file; existing process variables take precedence")
	flags.Usage = func() {
		fmt.Fprintln(stderr, "Usage: log-services [-env-file /path/to/env] migrate|check|serve|install-peer-metadata")
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 1 || (flags.Arg(0) != "migrate" && flags.Arg(0) != "check" && flags.Arg(0) != "serve" && flags.Arg(0) != "install-peer-metadata") {
		flags.Usage()
		return errors.New("choose migrate, check, serve or install-peer-metadata")
	}
	if *envFile != "" {
		if err := godotenv.Load(*envFile); err != nil {
			return errors.New("cannot load the requested environment file")
		}
	}
	if flags.Arg(0) == "install-peer-metadata" {
		return installPeerMetadata(ctx, stdout)
	}
	var settings config.Management
	var peerSettings config.PeerListener
	if flags.Arg(0) == "serve" {
		var err error
		peerSettings, err = config.LoadPeer(os.Getenv)
		if err != nil {
			return err
		}
		settings, err = config.LoadManagement(os.Getenv)
		if err != nil {
			return err
		}
	}
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		return err
	}
	processContext := ctx
	ctx, cancel := context.WithTimeout(ctx, cfg.MigrationTimeout)
	defer cancel()
	logger := slog.New(slog.NewJSONHandler(stderr, nil))
	logger.Info("database_connecting", "version", version)
	store, err := postgres.Open(ctx, cfg.Database)
	if err != nil {
		return err
	}
	defer store.Close()
	if flags.Arg(0) == "check" {
		if err := store.Verify(ctx); err != nil {
			return err
		}
		logger.Info("database_ready", "version", version)
		return nil
	}
	report, err := bootstrap.Initialize(ctx, store, func(state service.State) { logger.Info("startup_state", "state", state) })
	if err != nil {
		return err
	}
	logger.Info("database_ready", "version", version, "schema_version", report.Version)
	if flags.Arg(0) == "serve" {
		app := &management.Service{Store: store, WorkerID: rand.Text(), Version: version, StartedAt: time.Now().UTC()}
		if err := app.Beat(ctx, false); err != nil {
			return err
		}
		store.CloudFeedEnabled = peerSettings.CloudEnabled
		store.SnapshotsEnabled = peerSettings.SnapshotEnabled
		if peerSettings.CloudEnabled {
			// A fresh cloud installation is configured through the management API after it starts.
			if err := store.CloudReady(ctx); err != nil {
				logger.Warn("cloud_feed_waiting", "reason", "configure this node with the cloud capability in Log Service peer settings")
			}
		}
		if (peerSettings.ApplyEnabled || peerSettings.ForwardEnabled || peerSettings.PullEnabled) && os.Getenv("LOG_SERVICE_ENCRYPTION_KEY") == "" {
			return errors.New("peer application/forwarding requires the source runtime configuration and stable encryption key")
		}
		var databases httpapi.IntegrationUseCases
		var peerConfiguration httpapi.PeerUseCases
		var registry *postgres.AuthorityRegistry
		if os.Getenv("LOG_SERVICE_ENCRYPTION_KEY") != "" {
			vault, err := secrets.New(os.Getenv("LOG_SERVICE_ENCRYPTION_KEY"))
			if err != nil {
				return err
			}
			sourceConfig, err := config.SourceDatabase(os.Getenv)
			if err != nil {
				return err
			}
			probeClient := peerclient.New(peerSettings.AllowHTTP)
			defer probeClient.Close()
			registry, err = postgres.OpenAuthorityRegistry(processContext, sourceConfig)
			if err != nil {
				return err
			}
			defer registry.Close()
			peerConfiguration = &peerconfigapp.Service{Store: store, Vault: vault, Probe: probeClient, Authorities: registry, SourceID: os.Getenv("LOG_SERVICE_SOURCE_ID"), Flags: peerconfigapp.RuntimeFlags{Listener: peerSettings.Enabled, Apply: peerSettings.ApplyEnabled, Forward: peerSettings.ForwardEnabled, Cloud: peerSettings.CloudEnabled, Pull: peerSettings.PullEnabled, Snapshots: peerSettings.SnapshotEnabled, AllowHTTP: peerSettings.AllowHTTP}}
			catalog, err := postgres.OpenCatalog(processContext, sourceConfig)
			if err != nil {
				return err
			}
			defer catalog.Close()
			runtime := postgres.NewRuntime(store, sourceConfig, vault, os.Getenv("LOG_SERVICE_SOURCE_ID"), app.WorkerID, logger)
			runtime.PeerApplicationEnabled = peerSettings.ApplyEnabled
			runtimeContext, stopRuntime := context.WithCancel(processContext)
			runtime.Start(runtimeContext)
			defer func() { stopRuntime(); runtime.Wait() }()
			app.Runtime = runtime
			if peerSettings.ForwardEnabled {
				client := peerclient.New(peerSettings.AllowHTTP)
				defer client.Close()
				sender := postgres.PeerSender{Store: store, Secrets: vault, Transport: client}
				forwarding := postgres.NewForwardRuntime(store, sender, app.WorkerID, logger)
				forwardContext, stopForwarding := context.WithCancel(processContext)
				forwarding.Start(forwardContext)
				defer func() { stopForwarding(); forwarding.Wait() }()
				app.Runtime = management.RuntimeGroup{runtime, forwarding}
			}
			if peerSettings.PullEnabled {
				client := peerclient.New(peerSettings.AllowHTTP)
				defer client.Close()
				remote := postgres.CloudRemote{Store: store, Secrets: vault, Transport: client}
				pulling := postgres.NewPullRuntime(store, remote, app.WorkerID, logger)
				pullContext, stopPulling := context.WithCancel(processContext)
				pulling.Start(pullContext)
				defer func() { stopPulling(); pulling.Wait() }()
				app.Runtime = management.RuntimeGroup{app.Runtime, pulling}
			}
			if peerSettings.SnapshotEnabled {
				client := peerclient.New(peerSettings.AllowHTTP)
				defer client.Close()
				remote := postgres.BaselineRemote{Store: store, Secrets: vault, Transport: client}
				snapshots := postgres.NewSnapshotRuntime(store, sourceConfig, remote, app.WorkerID, os.Getenv("LOG_SERVICE_SOURCE_ID"), peerSettings.PullEnabled, logger)
				snapshotContext, stopSnapshots := context.WithCancel(processContext)
				snapshots.Start(snapshotContext)
				defer func() { stopSnapshots(); snapshots.Wait() }()
				app.Runtime = management.RuntimeGroup{app.Runtime, snapshots}
			}
			databases = &integrations.Service{Runtime: runtime, Store: store, Catalog: catalog, Probe: &postgres.Probe{Source: catalog, Service: store}, Secrets: vault, SourceID: os.Getenv("LOG_SERVICE_SOURCE_ID"), SourceName: sourceConfig.Name}
		}
		var peerHandler http.Handler
		if peerSettings.Enabled {
			// An unconfigured node starts its listener in a not-ready state instead of failing startup.
			if err := store.PeerReceiverReady(ctx); err != nil {
				logger.Warn("peer_listener_waiting", "reason", "configure this node in Log Service peer settings")
			}
			var auth peerapp.Authentication = store
			if registry != nil {
				auth = registryIdentity{Store: store, registry: registry}
			}
			if peerSettings.CloudEnabled {
				peerHandler = peerhttp.Handler(auth, peerapp.Receiver{Store: store}, store)
			} else {
				peerHandler = peerhttp.Handler(auth, peerapp.Receiver{Store: store})
			}
			peerHandler = awaitLocalNode(peerHandler, store.PeerReceiverReady)
		}
		cancel()
		return serveListeners(processContext, settings, peerSettings, httpapi.Handler(app, settings.Token, databases, peerConfiguration), peerHandler, app, logger)
	}
	return json.NewEncoder(stdout).Encode(report)
}

// installPeerMetadata upgrades scoring-side peer metadata only; it needs the source database settings, not the
// service database, and leaves guards disabled until an operator enables peer mode.
func installPeerMetadata(ctx context.Context, stdout io.Writer) error {
	sourceConfig, err := config.SourceDatabase(os.Getenv)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	source, err := postgres.Open(ctx, sourceConfig)
	if err != nil {
		return err
	}
	defer source.Close()
	version, err := source.InstallPeerMetadata(ctx)
	if err != nil {
		return err
	}
	return json.NewEncoder(stdout).Encode(map[string]any{"peer_metadata_version": version, "guards_enabled": false})
}
