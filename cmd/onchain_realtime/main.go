package main

import (
	"context"
	"os/signal"
	"realtime-onchain/internal/configs"
	"realtime-onchain/internal/miner/node"
	collectorBlock "realtime-onchain/internal/miner/node/collector/block"
	collectorRealtime "realtime-onchain/internal/miner/node/collector/realtime"
	"realtime-onchain/internal/miner/node/worker"
	alchemyClient "realtime-onchain/pkg/client/alchemy"
	clientKafka "realtime-onchain/pkg/client/kafka"
	"realtime-onchain/pkg/logging"
	"syscall"
)

func main() {
	// Инициализация логгера
	logger := logging.GetLogger()
	logger.Info("Logger initialized successfully")

	// Загрузка конфигурации
	cfg := configs.GetConfig(logger)
	if cfg.RealtimeConfig.ApiKey == "" {
		logger.Errorf("REALTIME_API_KEY is empty")
	} else {
		logger.Infof("REALTIME_API_KEY found")
	}

	// Создаем контекст с отменой и автоматической подпиской на сигналы
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Инициализация Alchemy клиента
	realtimeAlchemy := cfg.RealtimeConfig.Alchemy
	realtimeAlchemy.ApiKey = cfg.RealtimeConfig.ApiKey
	alchemy, err := alchemyClient.NewAlchemyClient(realtimeAlchemy, logger)
	if err != nil {
		logger.Fatalf("Failed to initialize Alchemy client: %v", err)
	}
	defer alchemy.Close()

	// Инициализация Kafka клиента
	kafkaClient := clientKafka.NewKafkaClient(cfg.Kafka)
	defer func() {
		if err := kafkaClient.Close(); err != nil {
			logger.Errorf("Failed to close Kafka client: %v", err)
		}
	}()

	// Инициализация BlockCollector
	blockCollector := collectorBlock.NewBlockCollector(alchemy, logger)

	// Инициализация RealtimeCollector
	realtimeCollector := collectorRealtime.NewRealtimeCollector(blockCollector)

	// Подписка на новые блоки
	blocksChan, err := realtimeCollector.SubscribeNewBlocks(ctx)
	if err != nil {
		logger.Fatalf("Failed to subscribe to new blocks: %v", err)
	}
	logger.Info("Subscribed to new blocks, waiting for incoming data...")

	//новые каналы для пула
	const workerPoolSize = 4
	jobsChan := make(chan uint64, 4)
	resultsChan := make(chan *node.Block)

	// Инициализация и запуск BlockTransfer worker
	blockTransfer := worker.NewBlockTransfer(logger, *kafkaClient)
	go blockTransfer.TransferBlocks(ctx, resultsChan)
	logger.Info("BlockTransfer started(Fan-in/Kafka)")

	//fan-out запуск пула процессов
	for i := 0; i < workerPoolSize; i++ {
		processor := worker.NewBlockProcessor(logger, blockCollector, jobsChan, resultsChan)
		go processor.ProcessBlocks(ctx)
	}
	logger.Infof("Worker pool started with %d parallel goroutines", workerPoolSize)

	//fan-out запуск диспатчера
	dispatcher := worker.NewDispatcher(logger, blocksChan, jobsChan)
	go dispatcher.Dispatch(ctx)

	// Ждем завершения по сигналу
	<-ctx.Done()
	logger.Info("Shutdown signal received, stopping services...")
}
