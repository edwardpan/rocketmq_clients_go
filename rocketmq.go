/*
 * Sipmle RocketMQ
 * This package provides a convenient API for RocketMQ operations
 */

package rocketmq

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	rocketmq_v5 "github.com/edwardpan/rocketmq-clients/golang/v5"
	rocketmq_v5_credentials "github.com/edwardpan/rocketmq-clients/golang/v5/credentials"
)

type SendResponse = rocketmq_v5.SendReceipt

// Config holds the configuration for RocketMQ clients
type Config struct {
	// Required parameters
	Endpoint      string
	ConsumerGroup string

	// Authentication parameters
	AccessKey string
	SecretKey string

	// Optional parameters with defaults
	// 消费poll阻塞等待时间，默认5s
	ConsumerAwaitDuration time.Duration // Default: 5s
	// 一次消费最大拉取消息数，默认16
	ConsumerMaxMessageNum int32 // Default: 16
	// 消费不可见时间，超过该时间未确认，broker会重新投递该消息，默认20s
	ConsumerInvisibleDuration time.Duration // Default: 20s
	// 消息过滤表达式，默认SUB_ALL
	ConsumerSubscriptionExpr *rocketmq_v5.FilterExpression // Default: SUB_ALL

	// 输出日志到控制台，默认false
	EnableConsoleLog bool // Default: false
}

// DefaultConfig returns a Config with default values
func DefaultConfig(endpoint, consumerGroup string) *Config {
	return &Config{
		Endpoint:                  endpoint,
		ConsumerGroup:             consumerGroup,
		ConsumerAwaitDuration:     time.Second * 5,
		ConsumerMaxMessageNum:     16,
		ConsumerInvisibleDuration: time.Second * 20,
		ConsumerSubscriptionExpr:  rocketmq_v5.SUB_ALL,
		EnableConsoleLog:          false,
	}
}

type BaseConsumer struct {
	consumer *rocketmq_v5.SimpleConsumer
	config   *Config
	topic    string
	mutex    sync.Mutex
	started  bool
}

// BaseProducer is the base struct for all producer types
type BaseProducer struct {
	producer *rocketmq_v5.Producer
	config   *Config
	topic    string
	mutex    sync.Mutex
	started  bool
}

// setupProducer creates and configures a new producer
func setupProducer(config *Config, topic string, options ...rocketmq_v5.ProducerOption) (rocketmq_v5.Producer, error) {
	if config.EnableConsoleLog {
		os.Setenv("mq.consoleAppender.enabled", "true")
		rocketmq_v5.ResetLogger()
	}

	producerConfig := &rocketmq_v5.Config{
		Endpoint:      config.Endpoint,
		ConsumerGroup: config.ConsumerGroup,
	}

	// Add credentials if provided
	producerConfig.Credentials = &rocketmq_v5_credentials.SessionCredentials{
		AccessKey:    config.AccessKey,
		AccessSecret: config.SecretKey,
	}

	// Add topic to options
	opts := append([]rocketmq_v5.ProducerOption{rocketmq_v5.WithTopics(topic)}, options...)

	producer, err := rocketmq_v5.NewProducer(producerConfig, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create producer: %w", err)
	}

	return producer, nil
}

// Start initializes the producer
func (p *BaseProducer) Start() error {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	if p.started {
		return nil
	}

	err := (*p.producer).Start()
	if err != nil {
		return fmt.Errorf("failed to start producer: %w", err)
	}

	p.started = true
	return nil
}

// Stop gracefully stops the producer
func (p *BaseProducer) Stop() {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	if !p.started {
		return
	}

	slog.InfoContext(context.TODO(), "Stopping producer...")

	(*p.producer).GracefulStop()
	p.started = false
}

// 创建新消息
func (p *BaseProducer) NewMessage(body []byte) *rocketmq_v5.Message {
	// TODO 使用goframe的结构池
	msg := &rocketmq_v5.Message{
		Topic: p.topic,
		Body:  body,
	}
	return msg
}

// 创建新消息，附带消息key
func (p *BaseProducer) NewMessageWithKeys(body []byte, keys ...string) *rocketmq_v5.Message {
	msg := p.NewMessage(body)
	msg.SetKeys(keys...)
	return msg
}

// 创建新消息，附带消息tag
func (p *BaseProducer) NewMessageWithTag(body []byte, tag string) *rocketmq_v5.Message {
	msg := p.NewMessage(body)
	msg.SetTag(tag)
	return msg
}

// 创建新消息，附带消息key和tag
func (p *BaseProducer) NewMessageWithKeysAndTag(body []byte, tag string, keys ...string) *rocketmq_v5.Message {
	msg := p.NewMessage(body)
	msg.SetKeys(keys...)
	msg.SetTag(tag)
	return msg
}
