package erpc

import (
	"fmt"

	"github.com/erpc/erpc/architecture/evm"
	"github.com/erpc/erpc/common"
)

// FullBlockSeed chooses the latest poll's payload before the request and
// admits its body only after intake accepted its header in the same term.
func (in *networkIntake) FullBlockSeed() (common.Network, evm.FullBlockSeed) {
	n := in.nw
	l := n.leader
	if l == nil || !l.leading.Load() || n.cacheDal == nil || !n.cfg.Evm.ChainTracker.LeaderFetch.FullBlocks {
		return nil, nil
	}
	epoch := l.epoch.Load()
	return n, func(u common.Upstream, sh evm.SourceHeader, body []byte) {
		if !l.leading.Load() || l.epoch.Load() != epoch {
			return
		}
		cur := sh.Cursor()
		hash := fmt.Sprintf("0x%x", cur.Hash)
		n.seedBlockResponse(u, "eth_getBlockByNumber", fmt.Sprintf("0x%x", cur.Number), true, body)
		n.seedBlockResponse(u, "eth_getBlockByHash", hash, true, body)
		n.seedBlockResponse(u, "eth_getBlockByHash", hash, false, sh.Raw())
	}
}
