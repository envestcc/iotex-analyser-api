package config

import (
	"context"
	"fmt"
	"io/ioutil"
	"log"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"

	"github.com/imdario/mergo"
	"github.com/iotexproject/iotex-core/v2/blockchain/genesis"
	homedir "github.com/mitchellh/go-homedir"
	"github.com/pkg/errors"
	"github.com/sethvargo/go-envconfig"
	"gopkg.in/yaml.v2"
)

var (
	// Default is the default config
	Default = Config{
		Server: Server{
			GrpcAPIPort: 8888,
			HTTPAPIPort: 8889,
			// The native gRPC port has no authentication or rate limiting, so
			// it listens on loopback only and exposes no reflection unless a
			// deployment opts in. The in-process GraphQL gateway connects over
			// loopback.
			GrpcListenHost:        "127.0.0.1",
			GrpcDisableReflection: true,
		},
		RateLimit: RateLimit{
			IssuerPerMinute: 5,
			IPEnabled:       false,
			IPPerMinute:     120,
			IPHeader:        "X-Real-IP",
			MaxConcurrent:   64,
			MaxTrackedKeys:  100000,
		},
		GraphQL: GraphQL{
			MaxBodyBytes:  64 * 1024,
			MaxRootFields: 10,
			MaxNodes:      10000,
		},
		Pagination: Pagination{
			MaxPageSize: 5000,
		},
		Database: Database{
			Driver: "postgres",
			Host:   "127.0.0.1",
			Port:   "5432",
			User:   "postgres",
			Name:   "test",
		},
		RPC:        "api.iotex.one:443",
		ArchiveRPC: "archive-api.mainnet.iotex.one:443",
		Genesis: Genesis{
			VoteWeightCalConsts: genesis.VoteWeightCalConsts{
				DurationLg: 1.2,
				AutoStake:  1,
				SelfStake:  1.06,
			},
			// Copied from iotex-core's genesis rather than imported: the field
			// landed in v2.5.0 and this module is on v2.2.0, whose dependency
			// graph no longer resolves (erigon-lib moved) without the replace
			// directives iotex-analyser carries. Two string constants that
			// change roughly never are not worth pulling erigon, pebble and
			// sentry into a read-only API to reach.
			//
			// Source: blockchain/genesis/genesis.go, Rewarding.HermesRewardVaultAddresses.
			// Verified against chain data 2026-08-31: on mainnet these are the
			// reward addresses of 44 and 15 candidates respectively, and every
			// other candidate has one of its own.
			HermesRewardVaultAddresses: []string{
				"io19604a05s2p3mecam2zz7d27hcr6ndyw80wvkmh",
				"io12mgttmfa2ffn9uqvn0yn37f4nz43d248l2ga85",
			},
		},
	}
)

type (
	Server struct {
		GrpcAPIPort int `yaml:"grpcApiPort" env:"GRPC_API_PORT"`
		HTTPAPIPort int `yaml:"httpApiPort" env:"HTTP_API_PORT"`
		// GrpcListenHost is the interface the native gRPC server binds to.
		// Defaults to 127.0.0.1: the native gRPC port has no JWT check and no
		// rate limit, so it should not be reachable from outside the host.
		// Use "0.0.0.0" (or "") to listen on every interface -- for example
		// inside a container whose gRPC port is published -- only where that
		// exposure is intended.
		GrpcListenHost string `yaml:"grpcListenHost" env:"GRPC_LISTEN_HOST"`
		// GrpcDisableReflection turns gRPC server reflection off (the
		// default). Set it to false to register reflection.
		GrpcDisableReflection bool `yaml:"grpcDisableReflection" env:"GRPC_DISABLE_REFLECTION"`
	}
	// RateLimit configures request quotas. All windows are one minute.
	RateLimit struct {
		// IssuerPerMinute is the quota for each JWT issuer address
		// (non-whitelisted issuers only).
		IssuerPerMinute int `yaml:"issuerPerMinute" env:"RATE_LIMIT_ISSUER_PER_MINUTE"`
		// IPEnabled turns on the per-client-IP quota for REST, GraphQL and the
		// unauthenticated endpoints. Off by default: it is only meaningful when
		// the reverse proxy in front of this service sets IPHeader to the real
		// client address (see README).
		IPEnabled   bool `yaml:"ipEnabled" env:"RATE_LIMIT_IP_ENABLED"`
		IPPerMinute int  `yaml:"ipPerMinute" env:"RATE_LIMIT_IP_PER_MINUTE"`
		// IPHeader names the request header that carries the client IP. When
		// the header is absent or not an IP, the connection's RemoteAddr is used.
		IPHeader string `yaml:"ipHeader" env:"RATE_LIMIT_IP_HEADER"`
		// MaxConcurrent caps how many requests from non-whitelisted callers
		// (and the unauthenticated endpoints) may be executing at once; more
		// get 503. It does not depend on who the caller claims to be. Zero uses
		// the default; a negative value disables the cap.
		MaxConcurrent int `yaml:"maxConcurrent" env:"RATE_LIMIT_MAX_CONCURRENT"`
		// MaxTrackedKeys bounds how many issuer / client-IP counters are kept
		// in memory; beyond it the least recently used counter is dropped.
		MaxTrackedKeys int `yaml:"maxTrackedKeys" env:"RATE_LIMIT_MAX_TRACKED_KEYS"`
	}
	// GraphQL bounds what one /graphql request may ask for.
	GraphQL struct {
		// MaxBodyBytes is the largest accepted request body / query string.
		MaxBodyBytes int64 `yaml:"maxBodyBytes" env:"GRAPHQL_MAX_BODY_BYTES"`
		// MaxRootFields is the most root fields (aliases and expanded
		// fragments included) one operation may select.
		MaxRootFields int `yaml:"maxRootFields" env:"GRAPHQL_MAX_ROOT_FIELDS"`
		// MaxNodes bounds how many selections (fields, fragment spreads,
		// inline fragments) the pre-execution analysis of one request may
		// visit; a request over it is rejected.
		MaxNodes int `yaml:"maxNodes" env:"GRAPHQL_MAX_NODES"`
	}
	// Pagination bounds list endpoints.
	Pagination struct {
		// MaxPageSize is the largest page a caller can obtain in one request;
		// larger requests are clamped to it.
		MaxPageSize uint64 `yaml:"maxPageSize" env:"MAX_PAGE_SIZE"`
	}
	Database struct {
		Driver   string `yaml:"driver" env:"DB_DRIVER"`
		Host     string `yaml:"host" env:"DB_HOST"`
		Port     string `yaml:"port" env:"DB_PORT"`
		User     string `yaml:"user"  env:"DB_USER"`
		Password string `yaml:"password"  env:"DB_PASSWORD"`
		Name     string `yaml:"name"  env:"DB_NAME"`
		Debug    bool   `yaml:"debug"  env:"DB_DEBUG"`
		// SkipAutoMigrate disables the GORM AutoMigrate run at startup. Required
		// when pointing the API at a read-only PG standby — AutoMigrate issues
		// DDL and a standby rejects writes with SQLSTATE 25006.
		SkipAutoMigrate bool `yaml:"skipAutoMigrate"  env:"DB_SKIP_AUTO_MIGRATE"`
	}
	Genesis struct {
		VoteWeightCalConsts genesis.VoteWeightCalConsts `yaml:"voteWeightCalConsts"`
		// HermesRewardVaultAddresses are the reward addresses whose delegates
		// the Hermes service pays out for. It is what separates a Hermes
		// delegate from one distributing rewards on its own terms -- both have
		// the IIP-59 opt-in bit clear, and only the reward address tells them
		// apart.
		//
		// Defaults to iotex-core's genesis list. Overridable because this API
		// carries no per-network genesis: config.Genesis holds a handful of
		// fields rather than the real thing, and common/epoch.go reads
		// genesis.Default outright. A network whose genesis sets a different
		// list therefore needs to say so here rather than have this answer
		// silently wrong.
		HermesRewardVaultAddresses []string `yaml:"hermesRewardVaultAddresses"`
	}
	Config struct {
		Server     Server     `yaml:"server"`
		RateLimit  RateLimit  `yaml:"rateLimit"`
		GraphQL    GraphQL    `yaml:"graphql"`
		Pagination Pagination `yaml:"pagination"`
		Database   Database   `yaml:"database"`
		RPC        string     `yaml:"rpc" env:"CHAIN_GRPC_ENDPOINT"`
		// RPCInsecure dials the chain endpoint without TLS. Defaults to false
		// so production endpoints keep their transport credentials; a local
		// node serves plaintext gRPC and otherwise fails every chain-meta
		// query with "first record does not look like a TLS handshake".
		RPCInsecure bool `yaml:"rpcInsecure" env:"CHAIN_GRPC_INSECURE"`
		// ArchiveRPC is the chain gRPC endpoint used for reads that address a
		// past height. The regular RPC pool is light nodes with
		// historyBlockRetention=256, so any historical ReadState against it
		// fails with "history is pruned"; the archive node is excluded from
		// that pool precisely so it can answer these. Empty falls back to RPC.
		ArchiveRPC         string  `yaml:"archiveRpc" env:"CHAIN_ARCHIVE_GRPC_ENDPOINT"`
		EthArchiveEndPoint string  `yaml:"ethArchiveEndPoint" env:"ETH_ARCHIVE_ENDPOINT"`
		LogPath            string  `yaml:"logPath" env:"LOG_PATH"`
		Genesis            Genesis `yaml:"genesis"`
	}
)

// GrpcReflectionEnabled reports whether gRPC reflection should be registered.
func (s Server) GrpcReflectionEnabled() bool {
	return !s.GrpcDisableReflection
}

// GrpcListenAddr is the address the native gRPC server listens on.
func (s Server) GrpcListenAddr() string {
	return net.JoinHostPort(s.GrpcListenHost, strconv.Itoa(s.GrpcAPIPort))
}

// GrpcDialAddr is the address in-process clients (the GraphQL gateway) use to
// reach the gRPC server: loopback unless a specific interface is configured.
func (s Server) GrpcDialAddr() string {
	host := s.GrpcListenHost
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		host = "127.0.0.1"
	}
	return net.JoinHostPort(host, strconv.Itoa(s.GrpcAPIPort))
}

// String masks the DB password so accidentally logging the config (e.g.
// main.go's startup `loaded config: %+v` line) doesn't leak the plaintext
// credential into container stdout. The alias type prevents infinite
// recursion — fmt won't call String on the alias since it has no method set.
func (d Database) String() string {
	type alias Database
	cp := alias(d)
	if cp.Password != "" {
		cp.Password = "***"
	}
	return fmt.Sprintf("%+v", cp)
}

func New(path string) (cfg *Config, err error) {
	body, err := ioutil.ReadFile(path)
	if err != nil {
		return cfg, errors.Wrap(err, "failed to read config content")
	}
	cfg = &Default
	var envCfg Config
	if err := envconfig.Process(context.Background(), &envCfg); err != nil {
		return cfg, errors.Wrap(err, "failed to process envconfig to struct")
	}
	if err = yaml.Unmarshal(body, cfg); err != nil {
		return cfg, errors.Wrap(err, "failed to unmarshal config to struct")
	}
	if err := mergo.Merge(&Default, envCfg, mergo.WithOverride); err != nil {
		return cfg, errors.Wrap(err, "failed to merge config")
	}
	// mergo skips zero values, so an env var set to "false" would not override
	// a true from the defaults or YAML. Apply every bool env var that is
	// present, whatever its value.
	if err := applyBoolEnv(reflect.ValueOf(&Default).Elem(), os.LookupEnv); err != nil {
		return cfg, err
	}
	return
}

// applyBoolEnv sets each bool field that has an `env` tag from its environment
// variable when that variable is present (even as "false"), and leaves the
// field alone when it is not.
func applyBoolEnv(v reflect.Value, lookup func(string) (string, bool)) error {
	t := v.Type()
	for i := 0; i < t.NumField(); i++ {
		f, ft := v.Field(i), t.Field(i)
		switch f.Kind() {
		case reflect.Struct:
			if err := applyBoolEnv(f, lookup); err != nil {
				return err
			}
		case reflect.Bool:
			name := strings.Split(ft.Tag.Get("env"), ",")[0]
			if name == "" {
				continue
			}
			raw, ok := lookup(name)
			if !ok {
				continue
			}
			b, err := strconv.ParseBool(strings.TrimSpace(raw))
			if err != nil {
				return errors.Wrapf(err, "invalid boolean in %s", name)
			}
			f.SetBool(b)
		}
	}
	return nil
}

var (
	// File names from which we attempt to read configuration.
	DefaultConfigFiles = []string{"config.yml", "config.yaml"}

	// Launchd doesn't set root env variables, so there is default
	DefaultConfigDirs = []string{getCurrentDirectory(), "~/.iotex-analyser-api", "/usr/local/etc/iotex-analyser-api", "/etc/iotex-analyser-api"}
)

func getCurrentDirectory() string {
	dir, err := filepath.Abs(filepath.Dir(os.Args[0]))
	if err != nil {
		log.Fatal(err)
	}
	return strings.Replace(dir, "\\", "/", -1)
}

// FileExists checks to see if a file exist at the provided path.
func FileExists(path string) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			// ignore missing files
			return false, nil
		}
		return false, err
	}
	f.Close()
	return true, nil
}

// FindDefaultConfigPath returns the first path that contains a config file.
// If none of the combination of DefaultConfigDirs and DefaultConfigFiles
// contains a config file, return empty string.
func FindDefaultConfigPath() string {
	for _, configDir := range DefaultConfigDirs {
		for _, configFile := range DefaultConfigFiles {
			dirPath, err := homedir.Expand(configDir)
			if err != nil {
				continue
			}
			path := filepath.Join(dirPath, configFile)
			if ok, _ := FileExists(path); ok {
				return path
			}
		}
	}
	return ""
}
