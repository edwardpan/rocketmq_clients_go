package rocketmq

import (
	"context"
	"fmt"

	rocketmq_v5 "github.com/edwardpan/rocketmq-clients/golang/v5"
)

// TransactionProducer handles transaction message sending operations
type TransactionProducer struct {
	BaseProducer
	checker *rocketmq_v5.TransactionChecker
}

// NewProducerTransaction creates a new producer for transaction messages
func NewProducerTransaction(config *Config, topic string, checker *rocketmq_v5.TransactionChecker) (*TransactionProducer, error) {
	producer, err := setupProducer(config, topic, rocketmq_v5.WithTransactionChecker(checker))
	if err != nil {
		return nil, err
	}

	return &TransactionProducer{
		BaseProducer: BaseProducer{
			producer: &producer,
			config:   config,
			topic:    topic,
			started:  false,
		},
		checker: checker,
	}, nil
}

// BeginTransaction starts a new transaction
func (p *TransactionProducer) BeginTransaction() rocketmq_v5.Transaction {
	return (*p.producer).BeginTransaction()
}

// SendWithTransaction sends a message with a transaction
func (p *TransactionProducer) SendWithTransaction(ctx context.Context, msg *rocketmq_v5.Message, tx rocketmq_v5.Transaction) ([]*SendResponse, error) {
	if !p.started {
		if err := p.Start(); err != nil {
			return nil, err
		}
	}

	return (*p.producer).SendWithTransaction(ctx, msg, tx)
}

// SendWithAutoCommit sends a message with a new transaction and automatically commits it
func (p *TransactionProducer) SendWithAutoCommit(ctx context.Context, msg *rocketmq_v5.Message) ([]*SendResponse, error) {
	if !p.started {
		if err := p.Start(); err != nil {
			return nil, err
		}
	}

	tx := p.BeginTransaction()
	resp, err := (*p.producer).SendWithTransaction(ctx, msg, tx)
	if err != nil {
		return nil, err
	}

	err = tx.Commit()
	if err != nil {
		return resp, fmt.Errorf("failed to commit transaction: %w", err)
	}

	return resp, nil
}
