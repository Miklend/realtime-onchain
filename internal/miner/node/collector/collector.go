// получение блока
package collector

import (
	"context"
	"fmt"
	"math/big"
	"realtime-onchain/internal/miner/node"
	alchemyClient "realtime-onchain/pkg/client/alchemy"
	"realtime-onchain/pkg/logging"
	"time"

	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/rpc"
	"golang.org/x/time/rate"
)

type blockCollector struct {
	client  *alchemyClient.Client
	logger  *logging.Logger
	limiter *rate.Limiter
}

func NewBlockCollector(client *alchemyClient.Client, logger *logging.Logger, limit int) node.Collector {
	return &blockCollector{
		client:  client,
		logger:  logger,
		limiter: rate.NewLimiter(rate.Limit(limit), 10),
	}
}

// Функция которая по номеру блока через клиента достает блок и сохраняет блок и все остальное в нашу модель
func (bc *blockCollector) CollectBlockByNumber(ctx context.Context, blockNumber uint64) (*node.Block, error) {
	// Получаем блок по номеру
	block, err := bc.client.Client.BlockByNumber(ctx, big.NewInt(int64(blockNumber)))
	if err != nil {
		return nil, fmt.Errorf("failed to fetch block %d: %w", blockNumber, err)
	}

	// Получаем квитанции блока по хешу блока
	blockNrOrHash := rpc.BlockNumberOrHashWithHash(block.Hash(), false)
	receipts, err := bc.client.Client.BlockReceipts(ctx, blockNrOrHash)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch receipts for block %d: %w", blockNumber, err)
	}

	// Преобразуем в нашу модель
	metrics := NewBlockMetrics(block, receipts)
	return &metrics, nil
}

func (bc *blockCollector) SubscribeNewBlocks(ctx context.Context, maxRetries int) (<-chan *node.Block, error) {
	out := make(chan *node.Block, 100)

	headers := make(chan *types.Header)
	sub, err := bc.client.Client.SubscribeNewHead(ctx, headers)
	if err != nil {
		return nil, fmt.Errorf("subscribe error: %w", err)
	}

	bc.logger.Infof("subscribed to chain: %s", bc.client.NetworkName)

	go func() {
		defer close(out)

		for {
			select {
			case <-ctx.Done():
				bc.logger.Infof("context cancelled for chain: %s", bc.client.NetworkName)
				return

			case err := <-sub.Err():
				bc.logger.Errorf("subscription error: %v", err)
				return

			case header := <-headers:
				if err := bc.limiter.Wait(ctx); err != nil {
					bc.logger.Errorf("rate limiter wait failed: %v", err)
					continue
				}

				var metrics *node.Block
				var blockErr error

				for attempt := 1; attempt <= maxRetries; attempt++ {
					pause := time.Duration(attempt*500) * time.Microsecond
					time.Sleep(pause)

					metrics, blockErr = bc.CollectBlockByNumber(ctx, header.Number.Uint64())
					if blockErr == nil {
						break
					}

					bc.logger.Warnf("attempt %d failed for block %d: %v", attempt, header.Number.Uint64(), blockErr)
					time.Sleep(time.Second * time.Duration(attempt))
				}

				if blockErr != nil {
					bc.logger.Errorf("block %d failed after %d attempts: %v", header.Number.Uint64(), maxRetries, blockErr)
					continue
				}

				select {
				case out <- metrics:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	return out, nil
}
