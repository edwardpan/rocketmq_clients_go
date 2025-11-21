package rocketmq

import (
	"context"

	rocketmq_v5 "github.com/edwardpan/rocketmq-clients/golang/v5"
)

// FIFOProducer handles ordered message sending operations
type FIFOProducer struct {
	BaseProducer
	defaultGroup string
}

// NewProducerFIFO creates a new producer for FIFO messages
func NewProducerFIFO(config *Config, topic string, defaultGroup string) (*FIFOProducer, error) {
	producer, err := setupProducer(config, topic)
	if err != nil {
		return nil, err
	}

	return &FIFOProducer{
		BaseProducer: BaseProducer{
			producer: &producer,
			config:   config,
			topic:    topic,
			started:  false,
		},
		defaultGroup: defaultGroup,
	}, nil
}

// SendInGroup sends a message in a specified message group
func (p *FIFOProducer) SendInGroup(ctx context.Context, msg *rocketmq_v5.Message, group string) ([]*SendResponse, error) {
	if !p.started {
		if err := p.Start(); err != nil {
			return nil, err
		}
	}

	msg.SetMessageGroup(group)
	return (*p.producer).Send(ctx, msg)
}

// Send sends a message using the default group
func (p *FIFOProducer) Send(ctx context.Context, msg *rocketmq_v5.Message) ([]*SendResponse, error) {
	return p.SendInGroup(ctx, msg, p.defaultGroup)
}
