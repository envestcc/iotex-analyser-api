package apiservice

import (
	"context"
	"strings"
	"testing"

	"github.com/iotexproject/iotex-analyser-api/api"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	testIoAddr  = "io1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqd39ym7"
	testHexAddr = "0x0102030405060708090a0b0c0d0e0f1011121314"
)

// Payload shapes seen in the 2026-11 attack (error-based exfiltration through the contract filter).
var nftInjectionPayloads = []string{
	"x' AND CAST('z'||COALESCE((SELECT current_user)::text,'<NULL>') AS int)=1 AND '1",
	"io1' OR '1'='1",
	"1; DROP TABLE store; --",
	testIoAddr + "'",
	"0x' /*",
	"io1QQQQQQQQQQQQQQQQQQQQQQQQQQQQQQQQD39YM7", // mixed case is not valid bech32
}

func TestNFTTransferFilter_RejectsInjection(t *testing.T) {
	for _, p := range nftInjectionPayloads {
		_, err := newNFTTransferFilter(p, "")
		require.Equal(t, codes.InvalidArgument, status.Code(err), "contract %q", p)
		_, err = newNFTTransferFilter("", p)
		require.Equal(t, codes.InvalidArgument, status.Code(err), "address %q", p)
	}
}

func TestNFTTransferFilter_ValuesOnlyInArgs(t *testing.T) {
	cases := []struct {
		contract, address string
		wantArgs          []interface{}
	}{
		{"", "", nil},
		{testIoAddr, "", []interface{}{testIoAddr, testIoAddr, testIoAddr}},
		{"", testHexAddr, []interface{}{testHexAddr, testHexAddr, testHexAddr, testHexAddr, testHexAddr, testHexAddr}},
		{"", "424242", []interface{}{"424242", "424242", "424242"}},
		{testHexAddr, "987654321", []interface{}{testHexAddr, "987654321", testHexAddr, "987654321", testHexAddr, "987654321"}},
	}
	for _, c := range cases {
		f, err := newNFTTransferFilter(c.contract, c.address)
		require.NoError(t, err)
		q, args := f.union(25)
		require.Equal(t, c.wantArgs, args)
		require.Equal(t, len(args), strings.Count(q, "?"), "placeholders vs args")
		for _, v := range []string{c.contract, c.address} {
			if v != "" {
				require.NotContains(t, q, v, "filter value must not be interpolated into SQL")
			}
		}
	}
}

func TestNFTTransferFilter_AcceptsValidInput(t *testing.T) {
	for _, c := range [][2]string{{testIoAddr, ""}, {strings.ToUpper(testHexAddr[:2]) + testHexAddr[2:], ""}, {"", testIoAddr}, {strings.ToUpper(testIoAddr), ""}, {"", strings.ToUpper(testIoAddr)}, {"", "115792089237316195423570985008687907853269984665640564039457584007913129639935"}} {
		_, err := newNFTTransferFilter(c[0], c[1])
		require.NoError(t, err, "%v", c)
	}
}

// The handler must reject a malicious filter before touching the database (no DB is connected here).
func TestGetNFTTransferList_RejectsInjectionBeforeQuery(t *testing.T) {
	svc := &XRC721Service{}
	_, err := svc.GetNFTTransferList(context.Background(), &api.GetNFTTransferListRequest{ContractAddress: nftInjectionPayloads[0]})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}
