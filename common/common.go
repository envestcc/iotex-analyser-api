package common

import (
	"github.com/iotexproject/iotex-address/address"
	"github.com/iotexproject/iotex-analyser-api/api/pagination"
	"github.com/iotexproject/iotex-analyser-api/config"
	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// HexPrefix is the prefix of ERC20 address in hex string
	HexPrefix = "0x"
	// DefaultPageSize is the size of page when pagination parameters are not set
	DefaultPageSize = 200
	// FallbackMaxPageSize is the page-size ceiling used when
	// config.Pagination.MaxPageSize is unset or zero.
	FallbackMaxPageSize = 1000
	// MaximumPage is the maximum page number
	MaximumPage = 100000
)

var (
	// ErrPaginationNotFound is the error indicating that pagination is not specified
	ErrPaginationNotFound = errors.New("pagination information is not found")
	// ErrPaginationInvalidOffset is the error indicating that pagination's offset parameter is invalid
	ErrPaginationInvalidOffset = errors.New("invalid pagination offset number")
	// ErrPaginationInvalidSize is the error indicating that pagination's size parameter is invalid
	ErrPaginationInvalidSize = errors.New("invalid pagination size number")
	// ErrInvalidParameter is the error indicating that invalid size
	ErrInvalidParameter = errors.New("invalid parameter number")
	// ErrActionTypeNotSupported is the error indicating that invalid action type
	ErrActionTypeNotSupported = errors.New("action type is not supported")
)

// MaxPageSize is the largest page a single request may obtain. It is read from
// config.Default.Pagination.MaxPageSize at call time.
func MaxPageSize() uint64 {
	if m := config.Default.Pagination.MaxPageSize; m > 0 {
		return m
	}
	return FallbackMaxPageSize
}

// PageLimit bounds a caller-supplied page size (or "limit"/"size"/"count"
// field) to [1, MaxPageSize()]. Zero means "not specified" and yields def, which
// is itself bounded, so no input can produce an unbounded query.
func PageLimit(n, def uint64) uint64 {
	if n == 0 {
		n = def
	}
	if m := MaxPageSize(); n > m {
		return m
	}
	if n == 0 {
		return 1
	}
	return n
}

// PageLimitCapped is PageLimit with an additional, tighter ceiling for
// endpoints whose queries are expensive enough to need one. The result never
// exceeds MaxPageSize() either, so lowering the global maximum also lowers
// these.
func PageLimitCapped(n, def, ceiling uint64) uint64 {
	n = PageLimit(n, def)
	if n > ceiling {
		return ceiling
	}
	return n
}

// PageLimitSigned is PageLimit for int64 request fields; non-positive values
// count as "not specified".
func PageLimitSigned(n int64, def uint64) uint64 {
	if n <= 0 {
		return PageLimit(0, def)
	}
	return PageLimit(uint64(n), def)
}

// PageOffsetOf bounds a caller-supplied skip/offset to MaximumPage.
func PageOffsetOf(n uint64) uint64 {
	if n > MaximumPage {
		return MaximumPage
	}
	return n
}

// PageOffsetSigned is PageOffsetOf for int64 request fields; negative values
// become 0.
func PageOffsetSigned(n int64) uint64 {
	if n <= 0 {
		return 0
	}
	return PageOffsetOf(uint64(n))
}

// PageSize returns the size of page: DefaultPageSize when pagination or its
// "first" is omitted, and never more than MaxPageSize().
func PageSize(req *pagination.Pagination) uint64 {
	if req == nil {
		return PageLimit(0, DefaultPageSize)
	}
	return PageLimit(req.GetFirst(), DefaultPageSize)
}

// PageBounds returns the [lo, hi) range of an in-memory list of total items
// that the request's pagination selects. lo == hi when skip is past the end.
func PageBounds(total uint64, req *pagination.Pagination) (lo, hi uint64) {
	lo = PageOffset(req)
	if lo >= total {
		return total, total
	}
	hi = total
	if size := PageSize(req); total-lo > size {
		hi = lo + size
	}
	return lo, hi
}

// PageOffset returns the offset of page
func PageOffset(req *pagination.Pagination) uint64 {
	if req == nil {
		return 0
	}
	return PageOffsetOf(req.GetSkip())
}

// PageSortBy returns the sort by of page
func PageSortBy(req *pagination.Pagination) string {
	if req == nil {
		return "desc"
	}
	return req.GetOrder()
}

// NormalizeAddress validates addr and returns its io1... form. A 0x/0X hex
// address is converted; any other non-empty string is returned unchanged
// (callers query by exact match). Empty, too-short and malformed hex
// addresses are rejected with codes.InvalidArgument rather than panicking on a
// slice of the prefix.
func NormalizeAddress(field, addr string) (string, error) {
	// No valid address is shorter than three characters; this also keeps the
	// prefix slice below in range and rejects a bare "0x".
	if len(addr) < 3 {
		return "", status.Errorf(codes.InvalidArgument, "invalid %s", field)
	}
	if addr[:2] == "0x" || addr[:2] == "0X" {
		add, err := address.FromHex(addr)
		if err != nil {
			return "", status.Errorf(codes.InvalidArgument, "invalid %s", field)
		}
		return add.String(), nil
	}
	return addr, nil
}

// Address returns the io address from the given string
func Address(addr string) (*string, error) {
	out, err := NormalizeAddress("address", addr)
	if err != nil {
		return nil, err
	}
	return &out, nil
}
