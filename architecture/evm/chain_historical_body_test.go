package evm

import (
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/erpc/erpc/blockstore"
	"github.com/erpc/erpc/common"
	"github.com/stretchr/testify/require"
)

func TestChainStore_BelowWindowFill(t *testing.T) {
	ctx := t.Context()
	hash, hdr, rec := blockFixture(1, testHash("e", 0), 1)
	h2, hdr2, rec2 := blockFixture(2, hash, 2)
	up := &fleetUpstream{receipts: map[string]json.RawMessage{"0x2": hdr2, h2: rec2}, calls: map[string]*atomic.Int32{}}
	opt := fleetOpts()
	opt.HistoricalTTL = time.Hour
	n, tr := newReplica(t, up, fleetConnector(t), opt, 10)
	s := chainStoreOf(n).store
	_, tip, _ := blockFixture(100, testHash("e", 99), 0)
	tr.Observe("src", tip, true)
	tr.Sync(ctx)
	require.NoError(t, s.PutFinalized(ctx, 1, hash))
	require.NoError(t, s.Put(ctx, blockstore.KindHeader, hash, hdr, time.Hour))
	require.NoError(t, s.Put(ctx, blockstore.KindReceipts, hash, rec, time.Hour))
	require.Eventually(t, func() bool { _, r, ok := HistoricalBlock(ctx, n, 1); return ok && r != nil }, time.Second, time.Millisecond)
	filter := map[string]any{"fromBlock": "0x1", "toBlock": "0x2", "address": fmt.Sprintf("0x%040x", 0xa1)}
	logs, ok := LogsFill(ctx, n, tr, logsFillFilter(filter))
	require.True(t, ok)
	require.Len(t, logs, 1)
	require.Contains(t, string(logs[0]), `"blockNumber":"0x2"`)
	require.Equal(t, 1, up.count("eth_getBlockReceipts"+h2))
	require.Zero(t, up.count("eth_getBlockByNumber0x1"))
	filter["toBlock"] = "0x3"
	logs, ok = LogsFill(ctx, n, tr, logsFillFilter(filter))
	require.False(t, ok)
	require.Nil(t, logs)
}

func TestChainStore_HistoricalBlockRPC(t *testing.T) {
	ctx := t.Context()
	opt := fleetOpts()
	opt.HistoricalTTL = time.Hour
	n, _ := newReplica(t, &fleetUpstream{}, fleetConnector(t), opt, 0)
	hash, slim, _ := blockFixture(7, testHash("e", 6), 1)
	var body map[string]any
	require.NoError(t, json.Unmarshal(slim, &body))
	body["transactions"] = []any{map[string]any{"hash": body["transactions"].([]any)[0], "nonce": "0x0"}}
	full, err := json.Marshal(body)
	require.NoError(t, err)
	req := func(method, ref string, full bool) *common.NormalizedRequest {
		r := common.NewNormalizedRequest(fmt.Appendf(nil, `{"jsonrpc":"2.0","id":"rpc","method":"%s","params":["%s",%t]}`, method, ref, full))
		r.TakeEvmHead(&common.EvmHead{Finalized: 10})
		return r
	}
	read := func(r *common.NormalizedRequest) *common.NormalizedResponse {
		handled, res, err := HandleNetworkPreForward(ctx, n, nil, r)
		require.NoError(t, err)
		require.Equal(t, handled, res != nil)
		return res
	}
	adopt := func(r *common.NormalizedRequest, raw []byte) {
		nr := common.NewNormalizedResponse().WithRequest(r).WithJsonRpcResponse(common.MustNewJsonRpcResponseFromBytes([]byte(`"rpc"`), raw, nil)).SetUpstream(fleetUpstreamId{})
		_, err := HandleNetworkPostForward(ctx, n, r, nr, nil)
		require.NoError(t, err)
	}
	byHash := req("eth_getBlockByHash", hash, true)
	adopt(byHash, full)
	require.Nil(t, read(byHash), "a hash alone cannot establish canonicality")
	adopt(req("eth_getBlockByNumber", "0x7", false), slim)
	for _, tc := range []struct{ method, ref string }{{"eth_getBlockByHash", hash}, {"eth_getBlockByNumber", "0x7"}} {
		for _, wantFull := range []bool{true, false} {
			r := req(tc.method, tc.ref, wantFull)
			require.Eventually(t, func() bool { return read(r) != nil }, time.Second, time.Millisecond)
			resp := read(r)
			require.True(t, resp.FromCache())
			j, err := resp.JsonRpcResponse(ctx)
			require.NoError(t, err)
			if wantFull {
				require.JSONEq(t, string(full), string(j.GetResultBytes()))
			} else {
				require.JSONEq(t, string(slim), string(j.GetResultBytes()))
			}
		}
	}
	require.Nil(t, read(req("eth_getBlockByNumber", "0x8", true)), "missing body")
	byHash.SetDirectives(&common.RequestDirectives{IntegritySelector: "authoritative"})
	require.Nil(t, read(byHash))
}
