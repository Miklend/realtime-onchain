package main

import (
	"context"
	"os/signal"
	"realtime-onchain/internal/configs"
	collectorHistory "realtime-onchain/internal/miner/node/collector/history"
	"realtime-onchain/pkg/logging"
	"syscall"
)

func main() {
	// Инициализация логгера
	logger := logging.GetLogger()
	logger.Info("Logger initialized successfully")

	// Загрузка конфигурации
	cfg := configs.GetConfig(logger)

	// Создание контекста с graceful shutdown
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Инициализация исторического коллектора
	hc, err := collectorHistory.NewHistoryCollector(cfg.Historical, logger)
	if err != nil {
		logger.Fatalf("Failed to create history collector: %v", err)
	}
	defer hc.Close()

	// Сбор диапазона блоков
	from, to := uint64(23000000), uint64(23000020)
	blockCh, err := hc.CollectRange(ctx, from, to)
	if err != nil {
		logger.Fatalf("Failed to collect block range [%d-%d]: %v", from, to, err)
	}

	count := 0
	for block := range blockCh {
		if block == nil {
			logger.Warnf("Received nil block")
			continue
		}
		count++
		logger.Infof("✅ Received block #%d | Hash: %s | Tx count: %d",
			block.Number, block.Hash, len(block.Transactions))
	}

	if count == 0 {
		logger.Warnf("No blocks received for range [%d-%d]", from, to)
	} else {
		logger.Infof("🎉 Successfully received %d blocks from range [%d-%d]", count, from, to)
	}
}
