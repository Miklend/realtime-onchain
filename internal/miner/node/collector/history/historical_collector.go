package collectorHistory

import (
	"context"
	"fmt"
	"realtime-onchain/internal/configs"
	"realtime-onchain/internal/miner/node"
	collectorBlock "realtime-onchain/internal/miner/node/collector/block"
	alchemyClient "realtime-onchain/pkg/client/alchemy"
	"realtime-onchain/pkg/logging"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// Методы Alchemy с их CU-стоимостью
var cuCost = map[string]int{
	"eth_getBlockByNumber": 20,
	"eth_getBlockReceipts": 200,
}

// historyCollector — менеджер исторических запросов с CU-лимитом и батчем
type historyCollector struct {
	blockCollectors   []node.BlockCollector
	logger            logging.Logger
	cuLimiterPerSec   *rate.Limiter
	cuLimiterPer10Sec *rate.Limiter
	reqLimiter        *rate.Limiter
	maxBatchSize      int
	maxRetries        int
}

// NewHistoryCollector — инициализация с учётом лимитов CU и батча
func NewHistoryCollector(cfg configs.HistoricalConfig, logger *logging.Logger) (node.HistoricalCollector, error) {
	if len(cfg.ApiKeys) == 0 {
		return nil, fmt.Errorf("no API keys provided in historical config")
	}

	var collectors []node.BlockCollector
	for i, key := range cfg.ApiKeys {
		if key == "" {
			logger.Warnf("Skipping empty API key at index %d", i)
			continue
		}
		cfga := cfg.Alchemy
		cfga.ApiKey = key

		client, err := alchemyClient.NewAlchemyClient(cfga, logger)
		if err != nil {
			return nil, fmt.Errorf("failed to create alchemy client for key[%d]: %w", i, err)
		}

		bc := collectorBlock.NewBlockCollector(client, logger)
		collectors = append(collectors, bc)
		logger.Infof("Initialized historical block collector #%d (key prefix: %s...)", i+1, key[:6])
	}

	if len(collectors) == 0 {
		return nil, fmt.Errorf("no valid API clients were created from config")
	}

	// Настройки лимитов
	cuLimiterPerSec := rate.NewLimiter(rate.Limit(cfg.ComputeUnitsPerSecond), cfg.ComputeUnitsPerSecond)
	cuLimiterPer10Sec := rate.NewLimiter(rate.Every(10*time.Second/time.Duration(cfg.ComputeUnitsPer10seconds)), cfg.ComputeUnitsPer10seconds)
	reqLimiter := rate.NewLimiter(rate.Limit(cfg.RequestPerSecond), cfg.RequestPerSecond)

	hc := &historyCollector{
		blockCollectors:   collectors,
		logger:            *logger,
		cuLimiterPerSec:   cuLimiterPerSec,
		cuLimiterPer10Sec: cuLimiterPer10Sec,
		reqLimiter:        reqLimiter,
		maxRetries:        cfg.MaxRetries,
	}

	logger.Infof("History collector initialized: workers=%d, CU/s=%d, CU/10s=%d, req/s=%d, retries=%d",
		len(collectors),
		cfg.ComputeUnitsPerSecond,
		cfg.ComputeUnitsPer10seconds,
		cfg.RequestPerSecond,
		cfg.MaxRetries,
	)

	return hc, nil
}

// CollectRange — собирает блоки в диапазоне
func (hc *historyCollector) CollectRange(ctx context.Context, from, to uint64) (<-chan *node.Block, error) {
	out := make(chan *node.Block, 100)
	var wg sync.WaitGroup

	total := to - from + 1

	// CU на один блок
	cuPerBlock := cuCost["eth_getBlockByNumber"] + cuCost["eth_getBlockReceipts"]

	// Вычисляем maxBatchSize на основе CU/сек лимита
	maxBlocksPerBatch := int(500 / float64(cuPerBlock))
	if maxBlocksPerBatch < 1 {
		maxBlocksPerBatch = 1
	}
	hc.maxBatchSize = maxBlocksPerBatch

	batches := makeBatches(from, to, hc.maxBatchSize)
	hc.logger.Infof("Collecting blocks [%d - %d] (%d total, %d batches, batchSize=%d)",
		from, to, total, len(batches), hc.maxBatchSize)

	go func() {
		defer close(out)

		for i, batch := range batches {
			batchCopy := batch
			batchIndex := i

			wg.Add(1)
			go func() {
				defer wg.Done()

				collector := hc.SelectCollector(batchIndex)
				cuPerBatch := cuPerBlock * len(batchCopy)

				var result []node.Block
				var err error

				for attempt := 0; attempt < hc.maxRetries; attempt++ {
					// Ждём лимитеры перед каждым запросом (учитываем retries)
					if err := hc.cuLimiterPerSec.WaitN(ctx, cuPerBatch); err != nil {
						hc.logger.Warnf("CU/sec limiter blocked batch %d: %v", batchIndex, err)
						return
					}
					if err := hc.cuLimiterPer10Sec.WaitN(ctx, cuPerBatch); err != nil {
						hc.logger.Warnf("CU/10s limiter blocked batch %d: %v", batchIndex, err)
						return
					}
					if err := hc.reqLimiter.Wait(ctx); err != nil {
						hc.logger.Warnf("Request limiter blocked batch %d: %v", batchIndex, err)
						return
					}

					result, err = collector.PostBatch(ctx, batchCopy)
					if err == nil {
						break
					}

					hc.logger.Warnf("Batch %d failed (attempt %d/%d): %v", batchIndex, attempt+1, hc.maxRetries, err)
					time.Sleep(time.Second * time.Duration(attempt+1)) // экспоненциальная задержка
				}

				if err != nil {
					hc.logger.Errorf("Batch %d permanently failed: %v", batchIndex, err)
					return
				}

				for i := range result {
					select {
					case out <- &result[i]:
					case <-ctx.Done():
						hc.logger.Warnf("Collection canceled: %v", ctx.Err())
						return
					}
				}

				// Короткая пауза между батчами для снижения пиков
				time.Sleep(50 * time.Millisecond)
			}()
		}

		// Ждём завершения всех горутин перед закрытием канала
		wg.Wait()
	}()

	return out, nil
}

// Разбивает диапазон блоков на батчи
func makeBatches(from, to uint64, size int) [][]uint64 {
	var batches [][]uint64
	for start := from; start <= to; start += uint64(size) {
		end := start + uint64(size) - 1
		if end > to {
			end = to
		}
		var b []uint64
		for i := start; i <= end; i++ {
			b = append(b, i)
		}
		batches = append(batches, b)
	}
	return batches
}

// Равномерно распределяем API-ключи
func (hc *historyCollector) SelectCollector(batchIndex int) node.BlockCollector {
	return hc.blockCollectors[batchIndex%len(hc.blockCollectors)]
}

func (hc *historyCollector) Close() {
	for _, block := range hc.blockCollectors {
		if block != nil {
			block.Client().Close()
		}
	}
}
