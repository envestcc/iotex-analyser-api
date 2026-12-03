package common

import (
	"testing"

	"github.com/iotexproject/iotex-address/address"
	"github.com/iotexproject/iotex-analyser-api/api/pagination"
	"github.com/iotexproject/iotex-analyser-api/config"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func withMaxPageSize(t *testing.T, n uint64) {
	t.Helper()
	saved := config.Default.Pagination
	config.Default.Pagination.MaxPageSize = n
	t.Cleanup(func() { config.Default.Pagination = saved })
}

func TestPageSizeIsCappedByConfig(t *testing.T) {
	withMaxPageSize(t, 1000)
	require.Equal(t, uint64(1000), PageSize(&pagination.Pagination{First: 1 << 40}))
	require.Equal(t, uint64(1000), PageSize(&pagination.Pagination{First: 1001}))
	require.Equal(t, uint64(1000), PageSize(&pagination.Pagination{First: 1000}))
	require.Equal(t, uint64(999), PageSize(&pagination.Pagination{First: 999}))
	require.Equal(t, uint64(1), PageSize(&pagination.Pagination{First: 1}))

	withMaxPageSize(t, 50)
	require.Equal(t, uint64(50), PageSize(&pagination.Pagination{First: 1000}), "the limit follows the config")
}

func TestPageSizeDefaultsWhenOmitted(t *testing.T) {
	withMaxPageSize(t, 1000)
	require.Equal(t, uint64(DefaultPageSize), PageSize(nil))
	// An omitted/zero "first" used to mean "no limit" downstream.
	require.Equal(t, uint64(DefaultPageSize), PageSize(&pagination.Pagination{Skip: 10}))
	withMaxPageSize(t, 100)
	require.Equal(t, uint64(100), PageSize(nil), "default is bounded by the cap too")
}

func TestMaxPageSizeFallsBackWhenUnset(t *testing.T) {
	withMaxPageSize(t, 0)
	require.Equal(t, uint64(FallbackMaxPageSize), MaxPageSize())
	require.Equal(t, uint64(FallbackMaxPageSize), PageSize(&pagination.Pagination{First: 1 << 40}))
}

func TestPageLimit(t *testing.T) {
	withMaxPageSize(t, 1000)
	require.Equal(t, uint64(25), PageLimit(0, 25))
	require.Equal(t, uint64(7), PageLimit(7, 25))
	require.Equal(t, uint64(1000), PageLimit(1<<62, 25))
	require.Equal(t, uint64(1000), PageLimit(0, 5000), "the default is capped too")
	require.Equal(t, uint64(1), PageLimit(0, 0), "never zero (gorm treats LIMIT 0 as no limit)")
	require.Equal(t, uint64(20), PageLimitSigned(-5, 20))
	require.Equal(t, uint64(20), PageLimitSigned(0, 20))
	require.Equal(t, uint64(1000), PageLimitSigned(1<<62, 20))
	require.Equal(t, uint64(3), PageLimitSigned(3, 20))
}

func TestPageOffset(t *testing.T) {
	require.Equal(t, uint64(0), PageOffset(nil))
	require.Equal(t, uint64(42), PageOffset(&pagination.Pagination{Skip: 42}))
	require.Equal(t, uint64(MaximumPage), PageOffset(&pagination.Pagination{Skip: 1 << 40}))
	require.Equal(t, uint64(MaximumPage), PageOffsetOf(1<<40))
	require.Equal(t, uint64(0), PageOffsetSigned(-1))
	require.Equal(t, uint64(MaximumPage), PageOffsetSigned(1<<40))
}

func TestAddressRejectsShortAndMalformedWithoutPanic(t *testing.T) {
	for _, in := range []string{"", "0", "x", "0x", "0X", "0xzz", "0xg1"} {
		t.Run("input="+in, func(t *testing.T) {
			require.NotPanics(t, func() {
				_, err := Address(in)
				require.Error(t, err)
				require.Equal(t, codes.InvalidArgument, status.Code(err))
				_, err = NormalizeAddress("address", in)
				require.Equal(t, codes.InvalidArgument, status.Code(err))
			})
		})
	}
}

func TestAddressNormalizes(t *testing.T) {
	hexAddr := "0x0000000000000000000000000000000000000001"
	want, err := address.FromHex(hexAddr)
	require.NoError(t, err)
	got, err := Address(hexAddr)
	require.NoError(t, err)
	require.Equal(t, want.String(), *got)
	got, err = Address("io1abc")
	require.NoError(t, err)
	require.Equal(t, "io1abc", *got)
}

func TestPageLimitCapped(t *testing.T) {
	withMaxPageSize(t, 5000)
	require.Equal(t, uint64(100), PageLimitCapped(1<<40, 20, 100), "the endpoint ceiling applies")
	require.Equal(t, uint64(20), PageLimitCapped(0, 20, 100))
	require.Equal(t, uint64(50), PageLimitCapped(50, 20, 100))
	withMaxPageSize(t, 7)
	require.Equal(t, uint64(7), PageLimitCapped(1<<40, 20, 100), "a lower global maximum wins")
	require.Equal(t, uint64(7), PageLimitCapped(0, 50, 100), "so does it for the default")
}
