package config

import "testing"

// TestPeerListenerConfiguration keeps the network receiver opt-in without weakening private management settings.
func TestPeerListenerConfiguration(t *testing.T) {
	for _, test := range []struct {
		enabled, address, cert, key string
		valid                       bool
	}{
		{"", "", "", "", true}, {"false", "bad", "", "", true}, {"true", "", "", "", true},
		{"true", "192.168.1.10:3011", "", "", true}, {"true", "0.0.0.0:3011", "", "", true},
		{"true", "[::1]:3011", "cert", "key", true}, {"TRUE", "", "", "", false},
		{"true", ":3011", "", "", false}, {"true", "127.0.0.1:0", "", "", false},
		{"true", "127.0.0.1:70000", "", "", false}, {"true", "127.0.0.1:3011", "cert", "", false},
	} {
		values := map[string]string{"LOG_SERVICE_PEER_ENABLED": test.enabled, "LOG_SERVICE_PEER_HTTP_ADDRESS": test.address, "LOG_SERVICE_PEER_TLS_CERT_FILE": test.cert, "LOG_SERVICE_PEER_TLS_KEY_FILE": test.key}
		cfg, err := LoadPeer(func(key string) string { return values[key] })
		if (err == nil) != test.valid {
			t.Fatalf("unexpected peer configuration result: %v", err)
		}
		if test.enabled == "" && cfg.Enabled {
			t.Fatal("receiver enabled by default")
		}
	}
}

// TestPeerApplicationIsIndependentAndOptIn permits draining an existing inbox without exposing a listener.
func TestPeerApplicationIsIndependentAndOptIn(t *testing.T) {
	settings, err := LoadPeer(func(key string) string {
		if key == "LOG_SERVICE_PEER_APPLY_ENABLED" {
			return "true"
		}
		return ""
	})
	if err != nil || settings.Enabled || !settings.ApplyEnabled {
		t.Fatal("application role was tied to network listener enablement")
	}
	if _, err := LoadPeer(func(key string) string {
		if key == "LOG_SERVICE_PEER_APPLY_ENABLED" {
			return "yes"
		}
		return ""
	}); err == nil {
		t.Fatal("invalid application flag accepted")
	}
}

// TestPeerForwardingIsIndependentAndOptIn prevents accidental network sending or plaintext credentials on upgrade.
func TestPeerForwardingIsIndependentAndOptIn(t *testing.T) {
	settings, err := LoadPeer(func(string) string { return "" })
	if err != nil || settings.ForwardEnabled || settings.AllowHTTP {
		t.Fatal("forwarding or plaintext transport enabled by default")
	}
	settings, err = LoadPeer(func(key string) string {
		if key == "LOG_SERVICE_PEER_FORWARD_ENABLED" || key == "LOG_SERVICE_PEER_ALLOW_HTTP" {
			return "true"
		}
		return ""
	})
	if err != nil || !settings.ForwardEnabled || !settings.AllowHTTP || settings.Enabled || settings.ApplyEnabled {
		t.Fatal("sender was tied to receiver/application enablement")
	}
	for _, name := range []string{"LOG_SERVICE_PEER_FORWARD_ENABLED", "LOG_SERVICE_PEER_ALLOW_HTTP"} {
		if _, err := LoadPeer(func(key string) string {
			if key == name {
				return "yes"
			}
			return ""
		}); err == nil {
			t.Fatalf("invalid %s flag accepted", name)
		}
	}
}

// TestCloudRolesRequireExplicitApplicationAndSafeTransport validates startup before the listener can admit data.
func TestCloudRolesRequireExplicitApplicationAndSafeTransport(t *testing.T) {
	for _, test := range []struct {
		listener, apply, address, certificate, key string
		valid                                      bool
	}{
		{"false", "true", "", "", "", false},
		{"true", "false", "127.0.0.1:3011", "", "", false},
		{"true", "true", "127.0.0.1:3011", "", "", true},
		{"true", "true", "0.0.0.0:3011", "", "", false},
		{"true", "true", "0.0.0.0:3011", "cert", "key", true},
	} {
		values := map[string]string{"LOG_SERVICE_PEER_CLOUD_ENABLED": "true", "LOG_SERVICE_PEER_ENABLED": test.listener, "LOG_SERVICE_PEER_APPLY_ENABLED": test.apply, "LOG_SERVICE_PEER_HTTP_ADDRESS": test.address, "LOG_SERVICE_PEER_TLS_CERT_FILE": test.certificate, "LOG_SERVICE_PEER_TLS_KEY_FILE": test.key}
		if _, err := LoadPeer(func(key string) string { return values[key] }); (err == nil) != test.valid {
			t.Fatalf("unexpected cloud startup result: %v", err)
		}
	}
	settings, err := LoadPeer(func(key string) string {
		if key == "LOG_SERVICE_PEER_PULL_ENABLED" {
			return "true"
		}
		return ""
	})
	if err != nil || !settings.PullEnabled || settings.Enabled || settings.CloudEnabled {
		t.Fatal("retrieval unexpectedly opened an inbound listener")
	}
	for _, flag := range []string{"LOG_SERVICE_PEER_CLOUD_ENABLED", "LOG_SERVICE_PEER_PULL_ENABLED"} {
		if _, err := LoadPeer(func(key string) string {
			if key == flag {
				return "yes"
			}
			return ""
		}); err == nil {
			t.Fatal("invalid cloud/pull flag accepted")
		}
	}
}

// TestSnapshotOptInRequiresMatchingRoles prevents a binary upgrade from starting recovery or a new listener.
func TestSnapshotOptInRequiresMatchingRoles(t *testing.T) {
	for _, test := range []struct {
		snapshot, apply, pull string
		valid                 bool
	}{{"", "", "", true}, {"true", "", "true", false}, {"true", "true", "", false}, {"true", "true", "true", true}, {"yes", "true", "true", false}} {
		values := map[string]string{"LOG_SERVICE_PEER_SNAPSHOT_ENABLED": test.snapshot, "LOG_SERVICE_PEER_APPLY_ENABLED": test.apply, "LOG_SERVICE_PEER_PULL_ENABLED": test.pull}
		settings, err := LoadPeer(func(key string) string { return values[key] })
		if (err == nil) != test.valid {
			t.Fatalf("invalid snapshot role validation: %v", err)
		}
		if err == nil && settings.Enabled {
			t.Fatal("outbound snapshots unexpectedly opened a listener")
		}
	}
}
