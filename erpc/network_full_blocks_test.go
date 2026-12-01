package erpc

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/erpc/erpc/architecture/evm"
	"github.com/erpc/erpc/common"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"
)

type fullBlockWrites struct {
	countingCacheDAL
	writes chan string
}

func (c *fullBlockWrites) Set(ctx context.Context, req *common.NormalizedRequest, resp *common.NormalizedResponse) error {
	q, err := req.JsonRpcRequest(ctx)
	if err != nil {
		return err
	}
	r, err := resp.JsonRpcResponse(ctx)
	if err != nil {
		return err
	}
	c.writes <- fmt.Sprintf("%s %s %t %s", q.Method, q.Params[0], q.Params[1], r.GetResultBytes())
	return nil
}

func TestLeaderFullBlocksSeed(t *testing.T) {
	cfg := &common.EvmLeaderFetchConfig{Enabled: true}
	cache := &fullBlockWrites{writes: make(chan string, 8)}
	n := &Network{
		appCtx: t.Context(), logger: &log.Logger, cacheDal: cache, leader: &leaderFetch{},
		cfg: &common.NetworkConfig{Evm: &common.EvmNetworkConfig{
			ChainTracker: &common.EvmChainTrackerConfig{LeaderFetch: cfg},
		}},
	}
	in := newNetworkIntake(n)
	n.leader.leading.Store(true)
	_, seed := in.FullBlockSeed()
	require.Nil(t, seed, "default leader polls headers only")
	cfg.FullBlocks = true
	n.leader.leading.Store(false)
	_, seed = in.FullBlockSeed()
	require.Nil(t, seed, "a follower never polls full bodies")
	n.leader.leading.Store(true)
	_, seed = in.FullBlockSeed()
	require.NotNil(t, seed)
	h := "0x" + strings.Repeat("23", 32)
	thin := fmt.Sprintf(`{"number":"0x9","hash":%q,"parentHash":%q,"transactions":[%q]}`, h, h, h)
	full := fmt.Sprintf(`{"number":"0x9","hash":%q,"parentHash":%q,"transactions":[{"hash":%q}]}`, h, h, h)
	sh, err := evm.ParseSourceHeader([]byte(thin))
	require.NoError(t, err)
	n.leader.epoch.Add(1)
	seed(nil, sh, []byte(full))
	require.Empty(t, cache.writes, "a former term cannot populate the cache")
	_, seed = in.FullBlockSeed()
	seed(nil, sh, []byte(full))
	n.seedHeadBlock(nil, sh)
	var writes []string
	for range 4 {
		select {
		case key := <-cache.writes:
			writes = append(writes, key)
		case <-time.After(time.Second):
			t.Fatal("missing cache entry")
		}
	}
	require.ElementsMatch(t, []string{
		"eth_getBlockByNumber 0x9 true " + full, "eth_getBlockByNumber 0x9 false " + thin,
		"eth_getBlockByHash " + h + " true " + full, "eth_getBlockByHash " + h + " false " + thin,
	}, writes)
}
