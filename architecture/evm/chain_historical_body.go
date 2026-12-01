package evm

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"

	"github.com/erpc/erpc/blockstore"
	"github.com/erpc/erpc/common"
)

func storeRequestAllowed(req *common.NormalizedRequest, s *blockstore.Store) bool {
	d := req.Directives()
	return req.UpstreamPolicies() == common.UpstreamPoliciesConfigured && (d == nil || (d.UseUpstream == "" && d.IntegritySelector == "" && !req.ShouldSkipCacheRead(s.ConnectorID())))
}

// historicalQuery only admits an explicit reference and a request with known
// finality. A hash reference identifies a body, not a canonical height.
type historicalQuery struct {
	s                 *blockstore.Store
	t                 *ChainTracker
	number, finalized int64
	hash              string
	full              bool
	id                any
}

func historicalBodyQuery(ctx context.Context, n common.Network, req *common.NormalizedRequest, method string) (historicalQuery, bool) {
	cs := chainStoreOf(n)
	if cs == nil || !cs.store.Historical() || !storeRequestAllowed(req, cs.store) {
		return historicalQuery{}, false
	}
	q := historicalQuery{s: cs.store, t: lookupChainTracker(n, ""), number: -1}
	if head := req.EvmHead(); head != nil {
		q.finalized = head.Finalized
	} else if q.t != nil {
		q.finalized = q.t.finalizedHead()
	}
	if q.finalized <= 0 {
		return q, false
	}
	j, err := req.JsonRpcRequest(ctx)
	if err != nil || j == nil {
		return q, false
	}
	j.RLock()
	defer j.RUnlock()
	if len(j.Params) != 2 {
		return q, false
	}
	ref, ok := j.Params[0].(string)
	if !ok {
		return q, false
	}
	q.id = j.ID
	q.full, ok = j.Params[1].(bool)
	if !ok {
		return q, false
	}
	if method == "eth_getblockbyhash" {
		q.hash, ok = hashKey(ref)
		return q, ok
	}
	if !strings.HasPrefix(ref, "0x") {
		return q, false
	}
	q.number, err = common.HexToInt64(ref)
	return q, err == nil && q.number >= 0 && q.number <= q.finalized
}

func (q historicalQuery) accepts(h *blockstore.Header) bool {
	if !h.TxListed || h.Number > q.finalized || (q.number >= 0 && h.Number != q.number) || (q.hash != "" && q.hash != h.Hash) {
		return false
	}
	if q.t != nil {
		if pin := q.t.state.Load().pinAt(uint64(h.Number)); pin != nil && pin.hashHex != h.Hash {
			return false
		}
	}
	return true
}

func adoptHistoricalBody(ctx context.Context, n common.Network, req *common.NormalizedRequest, nr *common.NormalizedResponse, method string) {
	q, ok := historicalBodyQuery(ctx, n, req, method)
	if !ok {
		return
	}
	j, err := nr.JsonRpcResponse(ctx)
	if err != nil || j == nil || j.Error != nil {
		return
	}
	raw := j.GetResultBytes()
	if cap := q.s.Options().MaxPayloadBytes; cap > 0 && int64(len(raw)) > cap {
		return
	}
	h, err := blockstore.ParseHeader(raw)
	if err != nil || !q.accepts(h) {
		return
	}
	if q.number >= 0 {
		if err = q.s.PutFinalized(ctx, h.Number, h.Hash); err != nil {
			return
		}
	}
	if h.FullTransactions {
		if err := q.s.Put(ctx, blockstore.KindHistoricalBody, h.Hash, bytes.Clone(raw), q.s.Options().HistoricalTTL); err != nil {
			n.Logger().Debug().Err(err).Str("hash", h.Hash).Msg("historical body not shared")
		}
	}
}

func readHistoricalBody(ctx context.Context, n common.Network, req *common.NormalizedRequest, method string) *common.NormalizedResponse {
	q, ok := historicalBodyQuery(ctx, n, req, method)
	if !ok {
		return nil
	}
	hash := q.hash
	if hash == "" {
		hash, ok = q.s.FinalizedHash(ctx, q.number)
		if !ok {
			return nil
		}
	}
	raw, ok := q.s.Get(ctx, blockstore.KindHistoricalBody, hash)
	if !ok {
		return nil
	}
	h, err := blockstore.ParseHeader(raw)
	if err != nil || h.Hash != hash || !h.FullTransactions || !q.accepts(h) {
		q.s.CountInvalid(blockstore.KindHistoricalBody)
		return nil
	}
	if q.hash != "" {
		indexed, ok := q.s.FinalizedHash(ctx, h.Number)
		if !ok || indexed != hash {
			return nil
		}
	}
	if !q.full && len(h.TxHashes) > 0 {
		var body map[string]json.RawMessage
		if err := common.SonicCfg.Unmarshal(raw, &body); err != nil {
			return nil
		}
		body["transactions"], err = json.Marshal(h.TxHashes)
		if err != nil {
			return nil
		}
		raw, err = json.Marshal(body)
		if err != nil {
			return nil
		}
	}
	resp, err := common.NewJsonRpcResponseFromBytes(nil, raw, nil)
	if err != nil || resp.SetID(q.id) != nil {
		return nil
	}
	return common.NewNormalizedResponse().WithRequest(req).WithJsonRpcResponse(resp).SetFromCache(true)
}
