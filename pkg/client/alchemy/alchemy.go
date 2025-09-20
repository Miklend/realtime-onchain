package alchemyClient

import (
	"fmt"
	"realtime-onchain/internal/configs"
	"realtime-onchain/pkg/logging"

	"github.com/ethereum/go-ethereum/ethclient"
)

type Client struct {
	NetworkName string
	APIKey      string
	BaseURL     string
	Client      *ethclient.Client
}

func NewAlchemyClient(cfg configs.AlchemyConfig, logger *logging.Logger) (*Client, error) {
	apiKey := cfg.ApiKey

	fullURL := fmt.Sprintf("wss%s%s", cfg.NetworkName, apiKey)

	client, err := ethclient.Dial(fullURL)
	if err != nil {
		return nil, fmt.Errorf("failed connect to %s: %w", cfg.NetworkName, err)
	}

	return &Client{
		NetworkName: cfg.NetworkName,
		APIKey:      apiKey,
		BaseURL:     cfg.BaseURL,
		Client:      client,
	}, nil
}

func (a *Client) Close() {
	a.Client.Close()
}
