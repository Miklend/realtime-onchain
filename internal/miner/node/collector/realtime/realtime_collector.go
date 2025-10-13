// реалтайм сборщик блоков с подпиской на новые блоки
package collectorRealtime

import (
	"context"
	"realtime-onchain/internal/miner/node"
	"realtime-onchain/pkg/logging"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/core/types"
)

type realtimeCollector struct {
	bc     node.BlockCollector
	logger *logging.Logger
}

func NewRealtimeCollector(bc node.BlockCollector) node.RealtimeCollector {
	return &realtimeCollector{
		bc:     bc,
		logger: bc.Logger(),
	}
}

func (rc *realtimeCollector) SubscribeNewBlocks(ctx context.Context, maxRetries int) (<-chan *node.Block, error) {

	rc.logger.Info("Starting new block subscription")

	out := make(chan *node.Block, 100)
	headers := make(chan *types.Header)
	client := rc.bc.Client()
	sub, err := client.Client.SubscribeNewHead(ctx, headers)
	if err != nil {
		rc.logger.Errorf("Failed to subscribe to new headers: %v", err)
		return nil, err
	}

	rc.logger.Info("Successfully subscribed to new block headers")

	go func() {
		defer close(out)
		defer rc.logger.Info("Block subscription stopped")
		defer sub.Unsubscribe()

		for {
			select {
			case <-ctx.Done():
				rc.logger.Debug("Context cancelled, stopping subscription")
				return
			case err := <-sub.Err():
				rc.logger.Errorf("Subscription error: %v", err)
				return
			case header := <-headers:
				blockNumber := header.Number.Uint64()
				rc.logger.Debugf("New block header received: #%d", blockNumber)

				initialDelay := 500 * time.Millisecond
				rc.logger.Debugf("Waiting %v for block %d to be available...", initialDelay, blockNumber)

				select {
				case <-time.After(initialDelay):
					// продолжаем обработку
				case <-ctx.Done():
					rc.logger.Debug("Context cancelled during initial delay")
					return
				}

				var block *node.Block
				var blockErr error
				for attempt := 1; attempt <= maxRetries; attempt++ {
					block, blockErr = rc.bc.CollectBlockByNumber(ctx, blockNumber)
					if blockErr == nil {
						break
					}

					if strings.Contains(blockErr.Error(), "not found") ||
						strings.Contains(blockErr.Error(), "not available") {
						rc.logger.Debugf("Block %d not available yet (attempt %d/%d), waiting...",
							blockNumber, attempt, maxRetries)
					} else {
						rc.logger.Warnf("Attempt %d/%d failed for block %d: %v",
							attempt, maxRetries, blockNumber, blockErr)
					}

					if attempt < maxRetries {
						retryDelay := time.Duration(attempt) * 500 * time.Millisecond
						rc.logger.Debugf("Waiting %v before retry %d for block %d",
							retryDelay, attempt+1, blockNumber)

						select {
						case <-time.After(retryDelay):
							// продолжаем retry
						case <-ctx.Done():
							rc.logger.Debug("Context cancelled during retry delay")
							return
						}
					}
				}

				if blockErr != nil {
					if strings.Contains(blockErr.Error(), "not found") {
						rc.logger.Warnf("Block %d still not available after %d attempts",
							blockNumber, maxRetries)
					} else {
						rc.logger.Errorf("All %d attempts failed for block %d: %v",
							maxRetries, blockNumber, blockErr)
					}
					continue
				}

				rc.logger.Infof("Successfully processed block #%d", blockNumber)

				select {
				case out <- block:
					// Block sent successfully
				case <-ctx.Done():
					rc.logger.Debug("Context cancelled while sending block")
					return
				default:
					rc.logger.Warn("Block channel is full, dropping block")
				}
			}
		}
	}()

	return out, nil
}
