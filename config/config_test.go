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

func TestHardeningDefaults(t *testing.T) {
	c := load(t, "server:\n  grpcApiPort: 8888\n")
	require.Equal(t, 5, c.RateLimit.IssuerPerMinute)
	require.False(t, c.RateLimit.IPEnabled, "IP quota must default to off")
	require.Equal(t, 120, c.RateLimit.IPPerMinute)
	require.Equal(t, "X-Real-IP", c.RateLimit.IPHeader)
	require.Equal(t, 64, c.RateLimit.MaxConcurrent)
	require.Equal(t, 100000, c.RateLimit.MaxTrackedKeys)
	require.Equal(t, int64(64*1024), c.GraphQL.MaxBodyBytes)
	require.Equal(t, 10, c.GraphQL.MaxRootFields)
	require.Equal(t, 10000, c.GraphQL.MaxNodes)
	require.Equal(t, uint64(5000), c.Pagination.MaxPageSize)
	require.False(t, c.Server.GrpcReflectionEnabled(), "reflection is off by default")
	require.Equal(t, "127.0.0.1:8888", c.Server.GrpcListenAddr(), "native gRPC is loopback-only by default")
	require.Equal(t, "127.0.0.1:8888", c.Server.GrpcDialAddr())
}

func TestRepoConfigYAMLMatchesDefaults(t *testing.T) {
	body, err := os.ReadFile("../config.yml")
	require.NoError(t, err)
	c := load(t, string(body))
	require.Equal(t, 5, c.RateLimit.IssuerPerMinute)
	require.False(t, c.RateLimit.IPEnabled)
	require.Equal(t, 120, c.RateLimit.IPPerMinute)
	require.Equal(t, "X-Real-IP", c.RateLimit.IPHeader)
	require.Equal(t, 64, c.RateLimit.MaxConcurrent)
	require.Equal(t, 100000, c.RateLimit.MaxTrackedKeys)
	require.Equal(t, 10, c.GraphQL.MaxRootFields)
	require.False(t, c.Server.GrpcReflectionEnabled())
	require.Equal(t, "127.0.0.1:8888", c.Server.GrpcListenAddr())
}

func TestOptInToExternalGRPC(t *testing.T) {
	c := load(t, `
server:
  grpcApiPort: 9000
  grpcListenHost: 0.0.0.0
  grpcDisableReflection: false
`)
	require.True(t, c.Server.GrpcReflectionEnabled())
	require.Equal(t, "0.0.0.0:9000", c.Server.GrpcListenAddr())
	require.Equal(t, "127.0.0.1:9000", c.Server.GrpcDialAddr(), "the GraphQL gateway still dials loopback")
}

func TestExplicitEmptyHostListensEverywhere(t *testing.T) {
	c := load(t, "server:\n  grpcListenHost: \"\"\n")
	require.Equal(t, ":8888", c.Server.GrpcListenAddr())
}

func TestCustomValues(t *testing.T) {
	c := load(t, `
rateLimit:
  ipEnabled: true
  ipPerMinute: 60
  ipHeader: X-Client-IP
  issuerPerMinute: 10
  maxConcurrent: 8
  maxTrackedKeys: 500
graphql:
  maxBodyBytes: 1024
  maxRootFields: 3
  maxNodes: 50
pagination:
  maxPageSize: 1000
`)
	require.True(t, c.RateLimit.IPEnabled)
	require.Equal(t, 60, c.RateLimit.IPPerMinute)
	require.Equal(t, "X-Client-IP", c.RateLimit.IPHeader)
	require.Equal(t, 10, c.RateLimit.IssuerPerMinute)
	require.Equal(t, 8, c.RateLimit.MaxConcurrent)
	require.Equal(t, 500, c.RateLimit.MaxTrackedKeys)
	require.Equal(t, int64(1024), c.GraphQL.MaxBodyBytes)
	require.Equal(t, 3, c.GraphQL.MaxRootFields)
	require.Equal(t, 50, c.GraphQL.MaxNodes)
	require.Equal(t, uint64(1000), c.Pagination.MaxPageSize)
}

func TestEnvOverridesYAML(t *testing.T) {
	t.Setenv("GRPC_LISTEN_HOST", "10.1.2.3")
	t.Setenv("RATE_LIMIT_IP_ENABLED", "true")
	t.Setenv("MAX_PAGE_SIZE", "250")
	t.Setenv("RATE_LIMIT_MAX_CONCURRENT", "7")
	t.Setenv("GRAPHQL_MAX_ROOT_FIELDS", "4")
	c := load(t, "server:\n  grpcListenHost: 127.0.0.1\n")
	require.Equal(t, "10.1.2.3:8888", c.Server.GrpcListenAddr())
	require.Equal(t, "10.1.2.3:8888", c.Server.GrpcDialAddr())
	require.True(t, c.RateLimit.IPEnabled)
	require.Equal(t, uint64(250), c.Pagination.MaxPageSize)
	require.Equal(t, 7, c.RateLimit.MaxConcurrent)
	require.Equal(t, 4, c.GraphQL.MaxRootFields)
}

// An environment variable set to false must beat a true from YAML or from the
// built-in defaults; an unset variable must change nothing.
func TestEnvFalseOverridesTrue(t *testing.T) {
	t.Run("yaml true, env false", func(t *testing.T) {
		t.Setenv("RATE_LIMIT_IP_ENABLED", "false")
		t.Setenv("DB_DEBUG", "false")
		c := load(t, "rateLimit:\n  ipEnabled: true\ndatabase:\n  debug: true\n")
		require.False(t, c.RateLimit.IPEnabled)
		require.False(t, c.Database.Debug)
	})
	t.Run("default true, env false", func(t *testing.T) {
		t.Setenv("GRPC_DISABLE_REFLECTION", "false")
		c := load(t, "server:\n  grpcApiPort: 8888\n")
		require.True(t, c.Server.GrpcReflectionEnabled(), "built-in default is disabled; env false must enable it")
	})
	t.Run("yaml true, env unset", func(t *testing.T) {
		c := load(t, "rateLimit:\n  ipEnabled: true\n")
		require.True(t, c.RateLimit.IPEnabled)
	})
	t.Run("env true, yaml false", func(t *testing.T) {
		t.Setenv("RATE_LIMIT_IP_ENABLED", "true")
		c := load(t, "rateLimit:\n  ipEnabled: false\n")
		require.True(t, c.RateLimit.IPEnabled)
	})
	t.Run("invalid value is an error", func(t *testing.T) {
		t.Setenv("RATE_LIMIT_IP_ENABLED", "maybe")
		saved := Default
		t.Cleanup(func() { Default = saved })
		path := filepath.Join(t.TempDir(), "config.yml")
		require.NoError(t, os.WriteFile(path, []byte("server: {}\n"), 0o600))
		_, err := New(path)
		require.Error(t, err)
	})
}

func TestGrpcDialAddrForWildcardHosts(t *testing.T) {
	for _, host := range []string{"", "0.0.0.0", "::"} {
		require.Equal(t, "127.0.0.1:1234", Server{GrpcListenHost: host, GrpcAPIPort: 1234}.GrpcDialAddr(), host)
	}
}
