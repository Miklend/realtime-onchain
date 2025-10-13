// интерфейсы для сбора блоков
package node

import (
	"context"
	alchemyClient "realtime-onchain/pkg/client/alchemy"
	"realtime-onchain/pkg/logging"
)

// Интерфейс для исторического сбора блоков
type HistoricalCollector interface {
	CollectRange(ctx context.Context, from, to uint64) (<-chan *Block, error)
	SelectCollector(batchIndex int) BlockCollector
	Close()
}

// Интерфейс для realtime-сбора блоков
type RealtimeCollector interface {
	SubscribeNewBlocks(ctx context.Context, maxRetries int) (<-chan *Block, error)
}

// Интерфейс для общего сборщика блоков
type BlockCollector interface {
	CollectBlockByNumber(ctx context.Context, blockNumber uint64) (*Block, error)
	PostBatch(ctx context.Context, blocks []uint64) ([]Block, error)

	Client() *alchemyClient.Client
	Logger() *logging.Logger
}
