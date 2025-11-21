package rocketmq

import (
	"context"
	"fmt"

	rocketmq_v5 "github.com/edwardpan/rocketmq-clients/golang/v5"
)

// AsyncProducer handles asynchronous message sending operations
type AsyncProducer struct {
	BaseProducer
}

// NewProducerAsync creates a new producer for async messages
func NewProducerAsync(config *Config, topic string) (*AsyncProducer, error) {
	producer, err := setupProducer(config, topic)
	if err != nil {
		return nil, err
	}

	return &AsyncProducer{
		BaseProducer: BaseProducer{
			producer: &producer,
			config:   config,
			topic:    topic,
			started:  false,
		},
	}, nil
}

// SendAsync sends a message asynchronously with a callback
func (p *AsyncProducer) SendAsync(ctx context.Context, msg *rocketmq_v5.Message, callback func(context.Context, []*SendResponse, error)) error {
	if !p.started {
		if err := p.Start(); err != nil {
			return err
		}
	}

	if callback == nil {
		return fmt.Errorf("async message requires a callback function")
	}

	(*p.producer).SendAsync(ctx, msg, callback)
	return nil
}
