// обработка блока, из структуры блока из ноды в нашу структуру
package collector

import (
	"realtime-onchain/internal/miner/node"

	"github.com/ethereum/go-ethereum/core/types"
)

// Функция которая заполняет собственную модель блока
func NewBlockMetrics(block *types.Block, receipts []*types.Receipt) node.Block {
	if block == nil {
		return node.Block{}
	}

	metrics := node.Block{
		Transactions: NewTxs(block.Transactions(), receipts),
		//TODO: заполнить остальные поля блока при необходимости
	}

	return metrics
}

// Функция которая заполняет собственную модель транзакций
func NewTxs(txs []*types.Transaction, receipts []*types.Receipt) []node.Tx {
	if txs == nil {
		return nil
	}

	var metrics []node.Tx
	for i, tx := range txs {
		var receipt *types.Receipt
		if i < len(receipts) {
			receipt = receipts[i]
		}

		metrics = append(metrics, node.Tx{
			Receipt: NewReceipt(receipt),
			Hash:    tx.Hash().String(),
			//TODO: заполнить остальные поля транзакции при необходимости
		})
	}

	return metrics
}

// Функция которая заполняет собственную модель ответа транзакции
func NewReceipt(receipt *types.Receipt) *node.Receipt {
	if receipt == nil {
		return nil
	}

	return &node.Receipt{
		Logs: NewLogs(receipt.Logs),
		//TODO: заполнить поля квитанции при необходимости
	}
}

// Функция которая заполняет собственную модель логов
func NewLogs(logs []*types.Log) []node.Log {
	if logs == nil {
		return nil
	}

	var result []node.Log
	for _, log := range logs {
		result = append(result, node.Log{
			Address: log.Address.String(),
			// TODO
		})
	}
	return result
}
