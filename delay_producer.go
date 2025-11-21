package rocketmq

import (
	"context"
	"time"

	rocketmq_v5 "github.com/edwardpan/rocketmq-clients/golang/v5"
)

// DelayProducer handles delayed message sending operations
type DelayProducer struct {
	BaseProducer
}

// NewProducerDelay creates a new producer for delayed messages
func NewProducerDelay(config *Config, topic string) (*DelayProducer, error) {
	producer, err := setupProducer(config, topic)
	if err != nil {
		return nil, err
	}

	return &DelayProducer{
		BaseProducer: BaseProducer{
			producer: &producer,
			config:   config,
			topic:    topic,
			started:  false,
		},
	}, nil
}

// SendWithDelay sends a message with a specified delay
func (p *DelayProducer) SendWithDelay(ctx context.Context, msg *rocketmq_v5.Message, delay time.Duration) ([]*SendResponse, error) {
	if !p.started {
		if err := p.Start(); err != nil {
			return nil, err
		}
	}

	msg.SetDelayTimestamp(time.Now().Add(delay))
	return (*p.producer).Send(ctx, msg)
}
