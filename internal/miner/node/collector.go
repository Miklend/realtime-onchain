// интерфейсы для сбора блоков
package node

import (
	"context"
)

type Collector interface {
	CollectBlockByNumber(ctx context.Context, blockNumber uint64) (*Block, error)
	SubscribeNewBlocks(ctx context.Context, maxRetries int) (<-chan *Block, error)
}
