// точка входа
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"realtime-onchain/internal/configs"
	"realtime-onchain/internal/miner/node/collector"
	alchemyClient "realtime-onchain/pkg/client/alchemy"
	"realtime-onchain/pkg/logging"
	"syscall"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		cancel()
	}()

	logger := logging.GetLogger()
	logger.Infof("Logger initialized successfully")

	cfg := configs.GetConfig()

	alchemyClient, err := alchemyClient.NewAlchemyClient(cfg.Alchemy, logger)
	if err != nil {
		logger.Fatalf("%v", err)
	}
	defer alchemyClient.Close()

	collector := collector.NewBlockCollector(alchemyClient, logger, cfg.Alchemy.Limiter)

	block, err := collector.CollectBlockByNumber(ctx, 23000000)
	if err != nil {
		logger.Fatal(err)
	}
	fmt.Print(block)
}
