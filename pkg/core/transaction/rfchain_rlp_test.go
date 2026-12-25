package transaction

import (
	"bytes"
	"encoding/gob"
	"math/big"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRFChainTxOptRLPAndGobRoundtrip(t *testing.T) {
	t.Parallel()

	tx := NewTransaction([20]byte{1}, [20]byte{2}, big.NewInt(10), big.NewInt(0), 1, time.Now())
	tx.RFChainTxOpt = RFChainTxOpt{
		RFChainOp:   5,
		PayloadJSON: []byte(`{"type":"reserve","id":"tx-1"}`),
		OriginalID:  []byte("tx-1"),
	}

	require.Equal(t, RFChainTxType, tx.TxType())

	encoded, err := tx.Encode()
	require.NoError(t, err)
	require.NotEmpty(t, encoded)

	h, err := tx.Hash()
	require.NoError(t, err)
	require.Len(t, h, 32)

	var buf bytes.Buffer
	require.NoError(t, gob.NewEncoder(&buf).Encode(tx))

	var decoded Transaction
	require.NoError(t, gob.NewDecoder(&buf).Decode(&decoded))
	require.Equal(t, uint8(5), decoded.RFChainOp)
	require.Equal(t, tx.PayloadJSON, decoded.PayloadJSON)
	require.Equal(t, tx.OriginalID, decoded.OriginalID)
}
