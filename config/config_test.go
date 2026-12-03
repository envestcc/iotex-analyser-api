package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// load runs New against a copy of the defaults and restores them afterwards.
func load(t *testing.T, yaml string) Config {
	t.Helper()
	saved := Default
	t.Cleanup(func() { Default = saved })
	path := filepath.Join(t.TempDir(), "config.yml")
	require.NoError(t, os.WriteFile(path, []byte(yaml), 0o600))
	_, err := New(path)
	require.NoError(t, err)
	return Default
}

func TestHardeningDefaultsKeepCurrentBehaviour(t *testing.T) {
	c := load(t, "server:\n  grpcApiPort: 8888\n")
	require.Equal(t, 5, c.RateLimit.IssuerPerMinute)
	require.False(t, c.RateLimit.IPEnabled, "IP quota must default to off")
	require.Equal(t, 120, c.RateLimit.IPPerMinute)
	require.Equal(t, "X-Real-IP", c.RateLimit.IPHeader)
	require.Equal(t, uint64(5000), c.Pagination.MaxPageSize)
	require.True(t, c.Server.GrpcReflectionEnabled(), "reflection stays on by default")
	require.Equal(t, ":8888", c.Server.GrpcListenAddr(), "gRPC stays on all interfaces by default")
	require.Equal(t, "127.0.0.1:8888", c.Server.GrpcDialAddr())
}

func TestRepoConfigYAMLKeepsDefaults(t *testing.T) {
	body, err := os.ReadFile("../config.yml")
	require.NoError(t, err)
	c := load(t, string(body))
	require.Equal(t, 5, c.RateLimit.IssuerPerMinute)
	require.False(t, c.RateLimit.IPEnabled)
	require.Equal(t, 120, c.RateLimit.IPPerMinute)
	require.Equal(t, "X-Real-IP", c.RateLimit.IPHeader)
	require.True(t, c.Server.GrpcReflectionEnabled())
	require.Equal(t, ":8888", c.Server.GrpcListenAddr())
}

func TestRecommendedProductionValues(t *testing.T) {
	c := load(t, `
server:
  grpcApiPort: 9000
  grpcListenHost: 127.0.0.1
  grpcDisableReflection: true
rateLimit:
  ipEnabled: true
  ipPerMinute: 60
  ipHeader: X-Client-IP
  issuerPerMinute: 10
pagination:
  maxPageSize: 1000
`)
	require.False(t, c.Server.GrpcReflectionEnabled())
	require.Equal(t, "127.0.0.1:9000", c.Server.GrpcListenAddr())
	require.Equal(t, "127.0.0.1:9000", c.Server.GrpcDialAddr())
	require.True(t, c.RateLimit.IPEnabled)
	require.Equal(t, 60, c.RateLimit.IPPerMinute)
	require.Equal(t, "X-Client-IP", c.RateLimit.IPHeader)
	require.Equal(t, 10, c.RateLimit.IssuerPerMinute)
	require.Equal(t, uint64(1000), c.Pagination.MaxPageSize)
}

func TestEnvOverridesYAML(t *testing.T) {
	t.Setenv("GRPC_DISABLE_REFLECTION", "true")
	t.Setenv("GRPC_LISTEN_HOST", "10.1.2.3")
	t.Setenv("RATE_LIMIT_IP_ENABLED", "true")
	t.Setenv("MAX_PAGE_SIZE", "250")
	c := load(t, "server:\n  grpcDisableReflection: false\n")
	require.False(t, c.Server.GrpcReflectionEnabled(), "env must beat yaml")
	require.Equal(t, "10.1.2.3:8888", c.Server.GrpcListenAddr())
	require.Equal(t, "10.1.2.3:8888", c.Server.GrpcDialAddr())
	require.True(t, c.RateLimit.IPEnabled)
	require.Equal(t, uint64(250), c.Pagination.MaxPageSize)
}

func TestGrpcDialAddrForWildcardHosts(t *testing.T) {
	for _, host := range []string{"", "0.0.0.0", "::"} {
		require.Equal(t, "127.0.0.1:1234", Server{GrpcListenHost: host, GrpcAPIPort: 1234}.GrpcDialAddr(), host)
	}
}
