package rfchaincsv

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"math/big"
	"os"
	"strings"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/utils"
)

const Key = "rfchain_csv_source"

// Reader reads 9-column HardcodedRFchain/Ethereum CSV files:
// blockNumber,timestamp,txHash,from,to,value,gasPrice,gasUsed,isError.
type Reader struct {
	cr    *csv.Reader
	file  *os.File
	count uint64
	done  bool
}

func NewReader(filename string) (*Reader, error) {
	f, err := os.Open(filename)
	if err != nil {
		return nil, fmt.Errorf("open rfchain csv %s: %w", filename, err)
	}

	r := csv.NewReader(f)
	r.FieldsPerRecord = -1

	if _, err = r.Read(); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("read rfchain csv header: %w", err)
	}

	return &Reader{cr: r, file: f, count: 1}, nil
}

func (r *Reader) ReadTxs(size int64) ([]transaction.Transaction, error) {
	if r.done || size <= 0 {
		return nil, nil
	}

	out := make([]transaction.Transaction, 0, size)
	for int64(len(out)) < size {
		line, err := r.cr.Read()
		if errors.Is(err, io.EOF) {
			r.done = true
			_ = r.file.Close()

			break
		}

		if err != nil {
			r.done = true
			_ = r.file.Close()

			return nil, fmt.Errorf("read rfchain csv row: %w", err)
		}

		if len(line) < 6 {
			continue
		}

		fromStr := strings.TrimSpace(line[3])
		toStr := strings.TrimSpace(line[4])
		if fromStr == "" || toStr == "" || strings.EqualFold(fromStr, toStr) {
			continue
		}

		sender, err := utils.Hex2Addr(fromStr)
		if err != nil {
			continue
		}

		recipient, err := utils.Hex2Addr(toStr)
		if err != nil {
			continue
		}

		val, ok := new(big.Int).SetString(strings.TrimSpace(line[5]), 10)
		if !ok || val.Sign() <= 0 {
			continue
		}

		tx := transaction.NewTransaction(
			account.Address(sender),
			account.Address(recipient),
			val,
			big.NewInt(0),
			r.count,
			time.Now(),
		)
		r.count++
		out = append(out, *tx)
	}

	return out, nil
}
