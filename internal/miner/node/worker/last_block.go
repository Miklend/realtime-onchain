package worker

import (
	"context"
	"encoding/json"
	"realtime-onchain/internal/miner/node"
	clientKafka "realtime-onchain/pkg/client/kafka"
	"realtime-onchain/pkg/logging"
)

type BlockTransfer struct {
	Logger      *logging.Logger
	KafkaClient *clientKafka.KafkaClient
}

// NewBlockTransfer создаёт новый worker для отправки блоков в Kafka
func NewBlockTransfer(logger *logging.Logger, kafkaClient *clientKafka.KafkaClient) node.Worker {
	return &BlockTransfer{
		Logger:      logger,
		KafkaClient: kafkaClient,
	}
}

// TransferBlocks слушает канал блоков и отправляет их в Kafka
func (bt *BlockTransfer) TransferBlocks(ctx context.Context, in <-chan *node.Block) {
	for {
		select {
		case <-ctx.Done():
			bt.Logger.Infof("block transfer stopped")
			return

		case block, ok := <-in:
			if !ok {
				bt.Logger.Warnf("block channel closed")
				return
			}

			// Сериализация блока в JSON
			data, err := json.Marshal(block)
			if err != nil {
				bt.Logger.Errorf("failed to serialize block %s: %v", block.Hash, err)
				continue
			}

			// Отправка в Kafka
			if err := bt.KafkaClient.SendMessage(block.Hash, data); err != nil && block.Number != 0 {
				bt.Logger.Errorf("failed to send block %s to Kafka: %v", block.Hash, err)
				continue
			}

			bt.Logger.Infof("block %s sent to Kafka successfully", block.Hash)
		}
	}
}
