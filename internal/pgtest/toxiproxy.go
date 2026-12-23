//go:build integration || conformance

package pgtest

import (
	"context"
	"testing"
	"time"

	toxiproxy "github.com/Shopify/toxiproxy/v2/client"
	"github.com/testcontainers/testcontainers-go"
	tctoxiproxy "github.com/testcontainers/testcontainers-go/modules/toxiproxy"
	"github.com/testcontainers/testcontainers-go/network"
)

const (
	toxiproxyImage = "ghcr.io/shopify/toxiproxy:2.12.0"
	// toxiproxyListenPort is the first port the module gives a proxy.
	toxiproxyListenPort = 8666
	latencyToxic        = "shadow_latency"
)

// shadowRoute is the Toxiproxy proxy in front of the shadow. Toxiproxy
// dials shadow:5432 by its network alias on every connection, so the route
// survives a shadow restart, and its host port never changes.
type shadowRoute struct {
	proxy *toxiproxy.Proxy
	host  string
	port  string
}

func (c *Cluster) startShadowRoute(t testing.TB, ctx context.Context, clusterNetwork *testcontainers.DockerNetwork) {
	t.Helper()
	container, err := tctoxiproxy.Run(ctx, toxiproxyImage,
		tctoxiproxy.WithProxy("shadow", "shadow:5432"),
		network.WithNetwork([]string{"toxiproxy"}, clusterNetwork),
	)
	if container != nil {
		testcontainers.CleanupContainer(t, container)
	}
	if err != nil {
		t.Fatalf("start toxiproxy: %v", err)
	}
	host, port, err := container.ProxiedEndpoint(toxiproxyListenPort)
	if err != nil {
		t.Fatalf("toxiproxy endpoint: %v", err)
	}
	uri, err := container.URI(ctx)
	if err != nil {
		t.Fatalf("toxiproxy control endpoint: %v", err)
	}
	proxy, err := toxiproxy.NewClient(uri).Proxy("shadow")
	if err != nil {
		t.Fatalf("toxiproxy proxy: %v", err)
	}
	c.shadowRoute = &shadowRoute{proxy: proxy, host: host, port: port}
}

// SlowShadow adds delay to every round trip between the proxy and the
// shadow, on open connections and new ones. It needs HasShadowToxiproxy.
func (c *Cluster) SlowShadow(t testing.TB, delay time.Duration) {
	t.Helper()
	c.requireShadowRoute(t)
	if _, err := c.shadowRoute.proxy.AddToxic(latencyToxic, "latency", "downstream", 1,
		toxiproxy.Attributes{"latency": delay.Milliseconds()}); err != nil {
		t.Fatalf("add latency toxic: %v", err)
	}
}

// RestoreShadowSpeed removes SlowShadow's delay.
func (c *Cluster) RestoreShadowSpeed(t testing.TB) {
	t.Helper()
	c.requireShadowRoute(t)
	if err := c.shadowRoute.proxy.RemoveToxic(latencyToxic); err != nil {
		t.Fatalf("remove latency toxic: %v", err)
	}
}

func (c *Cluster) requireShadowRoute(t testing.TB) {
	t.Helper()
	if c.shadowRoute == nil {
		t.Fatal("the cluster has no Toxiproxy in front of the shadow; set Options.HasShadowToxiproxy")
	}
}
