package kafka

import (
	"context"
	"realtime-onchain/internal/configs"
	"time"

	"github.com/segmentio/kafka-go"
)

type KafkaClient struct {
	Broker string
	Writer *kafka.Writer
}

// NewKafkaClient создаёт KafkaClient с writer для указанного топика
func NewKafkaClient(cfg configs.KafkaConfig) *KafkaClient {

	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers:  []string{cfg.Broker},
		Topic:    cfg.Topic,
		Balancer: &kafka.LeastBytes{},
	})

	return &KafkaClient{
		Writer: writer,
		Broker: cfg.Broker,
	}
}

// SendMessage отправляет сообщение в Kafka
func (kc *KafkaClient) SendMessage(key string, value []byte) error {
	//TODO
	return nil
}

// Close закрывает writer
func (kc *KafkaClient) Close() error {
	if kc.Writer != nil {
		return kc.Writer.Close()
	}
	return nil
}

func (kc *KafkaClient) Ping() error {
	broker := kc.Broker

	dialer := &kafka.Dialer{
		Timeout:   2 * time.Second,
		DualStack: true,
	}

	// Пробуем соединиться с брокером TCP
	conn, err := dialer.DialContext(context.Background(), "tcp", broker)
	if err != nil {
		return err
	}
	defer conn.Close()
	return nil
}
