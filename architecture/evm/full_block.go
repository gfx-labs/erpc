package evm

import (
	"encoding/json"
	"fmt"

	"github.com/erpc/erpc/common"
)

// FullBlockSeed receives an accepted latest poll's transaction body alongside
// the hashes-only header passed to intake. Its lifetime is one leader term.
type FullBlockSeed func(common.Upstream, SourceHeader, []byte)

// hashesOnlyBlock projects a full block for intake and relay without dropping
// chain-specific fields or rounding JSON numbers. Never seed a missing body.
func hashesOnlyBlock(raw []byte) ([]byte, error) {
	var block map[string]json.RawMessage
	if err := json.Unmarshal(raw, &block); err != nil {
		return nil, err
	}
	var txs []struct {
		Hash string `json:"hash"`
	}
	if err := common.SonicCfg.Unmarshal(block["transactions"], &txs); err != nil {
		return nil, err
	}
	if txs == nil {
		return nil, fmt.Errorf("full block lacks transactions array")
	}
	hashes := make([]string, len(txs))
	for i, tx := range txs {
		var h [32]byte
		if !decodeHex32(tx.Hash, &h) {
			return nil, fmt.Errorf("transaction %d lacks a valid hash", i)
		}
		hashes[i] = tx.Hash
	}
	var err error
	block["transactions"], err = json.Marshal(hashes)
	if err != nil {
		return nil, err
	}
	return json.Marshal(block)
}
