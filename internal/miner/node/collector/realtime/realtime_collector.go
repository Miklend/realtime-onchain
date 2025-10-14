// реалтайм сборщик блоков с подпиской на новые блоки
package collectorRealtime

import (
	"context"
	"realtime-onchain/internal/miner/node"
	"realtime-onchain/pkg/logging"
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

func (rc *realtimeCollector) SubscribeNewBlocks(ctx context.Context) (<-chan uint64, error) {

	rc.logger.Info("Starting new block subscription")

	out := make(chan uint64, 100)

	go rc.runSubscriptionLoop(ctx, out)

	return out, nil
}

func (rc *realtimeCollector) runSubscriptionLoop(ctx context.Context, out chan<- uint64) {
	defer close(out)

	// Бесконечный цикл реконнекта
	for {
		select {
		case <-ctx.Done():
			rc.logger.Info("Context cancelled, stopping subscription loop.")
			return
		default:

		}

		rc.logger.Info("Attempting to connect and subscribe to new headers...")

		headers := make(chan *types.Header)
		client := rc.bc.Client()

		sub, err := client.Client.SubscribeNewHead(ctx, headers)
		if err != nil {
			rc.logger.Errorf("Failed to subscribe to new headers, retrying in 5 seconds: %v", err)
			select {
			// Таймаут 5 сек
			case <-time.After(5 * time.Second):
				continue
			case <-ctx.Done():
				return
			}
		}

		rc.logger.Info("Successfully subscribed. Entering processing loop.")

		func() {
			defer sub.Unsubscribe() // Отмена подписки при выходе с цикла

			for {
				select {
				case <-ctx.Done():
					rc.logger.Debug("Context cancelled, stopping processing.")
					return

				case err := <-sub.Err():
					// Критическая ошибка подписки/ падение сети.
					rc.logger.Errorf("Subscription error, breaking loop to reconnect: %v", err)
					return

				case header := <-headers:
					blockNumber := header.Number.Uint64()
					rc.logger.Debugf("New block header received: #%d", blockNumber)

					// Отправка в канал Fan-Out
					select {
					case out <- blockNumber:
						rc.logger.Infof("Dispatched block number #%d to job queue", blockNumber)
					case <-ctx.Done():
						return
					default:
						rc.logger.Warn("Output channel is full, dropping block number")
					}
				}
			}
		}()
		rc.logger.Warn("Subscription processing terminated due to error. Retrying connection in 5 seconds.")
		select {
		case <-time.After(5 * time.Second):
			continue
		case <-ctx.Done():
			return
		}
	}
}
