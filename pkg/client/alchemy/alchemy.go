package alchemyClient

import (
	"context"
	"fmt"
	"math/big"
	"realtime-onchain/internal/configs"
	"realtime-onchain/pkg/logging"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
)

type Client struct {
	NetworkName string
	APIKey      string
	BaseURL     string
	Client      *ethclient.Client
	RPCClient   *rpc.Client
	Logger      *logging.Logger
}

// NewAlchemyClient создает новый клиент
func NewAlchemyClient(cfg configs.AlchemyConfig, logger *logging.Logger) (*Client, error) {
	logger.Infof("Initializing Alchemy client for network: %s", cfg.NetworkName)

	apiKey := cfg.ApiKey
	fullURL := fmt.Sprintf("%s%s", cfg.BaseURL, apiKey)
	logger.Debugf("Connecting to Alchemy endpoint: %s...", fullURL)

	rpcClient, err := rpc.Dial(fullURL)
	if err != nil {
		logger.Errorf("Failed to connect to Alchemy network %s: %v", cfg.NetworkName, err)
		return nil, fmt.Errorf("failed connect to %s: %w", cfg.NetworkName, err)
	}

	ethClient := ethclient.NewClient(rpcClient)

	logger.Infof("Successfully connected to Alchemy network: %s", cfg.NetworkName)
	return &Client{
		NetworkName: cfg.NetworkName,
		APIKey:      apiKey,
		BaseURL:     cfg.BaseURL,
		Client:      ethClient,
		RPCClient:   rpcClient,
		Logger:      logger,
	}, nil
}

// Реализация методов EthereumClient

func (a *Client) BlockByNumber(ctx context.Context, number *big.Int) (*types.Block, error) {
	return a.Client.BlockByNumber(ctx, number)
}

func (a *Client) BlockReceipts(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash) ([]*types.Receipt, error) {
	return a.Client.BlockReceipts(ctx, blockNrOrHash)
}

func (a *Client) SubscribeNewHead(ctx context.Context, ch chan<- *types.Header) (ethereum.Subscription, error) {
	return a.Client.SubscribeNewHead(ctx, ch)
}

func (a *Client) Close() {
	a.Logger.Debugf("Closing Alchemy client connection for network: %s", a.NetworkName)
	a.Client.Close()
	a.RPCClient.Close()
}

// BatchCallContext — метод для выполнения batch-запросов
func (a *Client) BatchCallContext(ctx context.Context, batch []rpc.BatchElem) error {
	return a.RPCClient.BatchCallContext(ctx, batch)
}
