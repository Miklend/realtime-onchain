// общая работа с блокоми: сбор, метрики и т.д.
package collectorBlock

import (
	"realtime-onchain/internal/miner/node"
	alchemyClient "realtime-onchain/pkg/client/alchemy"
	"realtime-onchain/pkg/logging"
)

type blockCollector struct {
	client *alchemyClient.Client
	logger *logging.Logger
}

func NewBlockCollector(client *alchemyClient.Client, logger *logging.Logger) node.BlockCollector {
	logger.Info("Block collector initialized")
	return &blockCollector{
		client: client,
		logger: logger,
	}
}

func (bc *blockCollector) Client() *alchemyClient.Client {
	return bc.client
}
func (bc *blockCollector) Logger() *logging.Logger {
	return bc.logger
}
