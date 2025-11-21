package rocketmq

import (
	"context"

	rocketmq_v5 "github.com/edwardpan/rocketmq-clients/golang/v5"
)

// NormalProducer handles regular message sending operations
type NormalProducer struct {
	BaseProducer
}

// NewProducerNormal creates a new producer for normal messages
func NewProducerNormal(config *Config, topic string) (*NormalProducer, error) {
	producer, err := setupProducer(config, topic)
	if err != nil {
		return nil, err
	}

	return &NormalProducer{
		BaseProducer: BaseProducer{
			producer: &producer,
			config:   config,
			topic:    topic,
			started:  false,
		},
	}, nil
}

// Send sends a normal message
func (p *NormalProducer) Send(ctx context.Context, msg *rocketmq_v5.Message) ([]*SendResponse, error) {
	if !p.started {
		if err := p.Start(); err != nil {
			return nil, err
		}
	}

	return (*p.producer).Send(ctx, msg)
}
