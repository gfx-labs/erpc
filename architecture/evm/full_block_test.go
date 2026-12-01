package evm

import (
	"fmt"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fullPollIntake struct {
	covPollerIntake
	accept bool
	seeded []byte
}

func (i *fullPollIntake) FullBlockSeed() (common.Network, FullBlockSeed) {
	return &testNetwork{}, func(_ common.Upstream, _ SourceHeader, raw []byte) { i.seeded = raw }
}
func (i *fullPollIntake) Polled(id string, sh SourceHeader, malformed error, kind HeaderKind, sent time.Time) bool {
	return i.covPollerIntake.Polled(id, sh, malformed, kind, sent) && i.accept
}
func TestFullBlockPoll(t *testing.T) {
	hash := fmt.Sprintf("0x%064x", 123)
	block := func(transactions string) string {
		return fmt.Sprintf(`{"hash":%q,"parentHash":%q,"number":"0x7","extra":9007199254740993,"transactions":%s}`, hash, hash, transactions)
	}
	full := block(fmt.Sprintf(`[{"hash":%q,"input":"0x01"}]`, hash))
	for _, accept := range []bool{true, false} {
		t.Run(fmt.Sprintf("accepted=%t", accept), func(t *testing.T) {
			p, up, ctx := covPollerNew(t, "full-poll", func(method string, params []interface{}) (*common.NormalizedResponse, error) {
				assert.Equal(t, "eth_getBlockByNumber", method)
				assert.Equal(t, []interface{}{"latest", true}, params)
				return covPollerResult(full), nil
			})
			in := &fullPollIntake{accept: accept}
			p.BindIntake(in)
			a := p.Ask(ctx, common.HeadNeedHash, 0, time.Time{}, common.AskClock)
			require.NoError(t, a.Err)
			require.Equal(t, 1, up.callCount("eth_getBlockByNumber"))
			require.JSONEq(t, block(fmt.Sprintf(`[%q]`, hash)), string(in.header.Raw()))
			if accept {
				require.Equal(t, full, string(in.seeded))
			} else {
				require.Empty(t, in.seeded)
			}
		})
	}
	for _, bad := range []string{"null", `["` + hash + `"]`, `[{}]`, `[{"hash":"0x12"}]`} {
		_, err := hashesOnlyBlock([]byte(block(bad)))
		require.Error(t, err)
	}
	slim, err := hashesOnlyBlock([]byte(block(`[]`)))
	require.NoError(t, err)
	require.JSONEq(t, block(`[]`), string(slim))
}
