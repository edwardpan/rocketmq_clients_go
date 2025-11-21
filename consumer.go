package rocketmq

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	rocketmq_v5 "github.com/edwardpan/rocketmq-clients/golang/v5"
	rocketmq_v5_credentials "github.com/edwardpan/rocketmq-clients/golang/v5/credentials"
)

// Consumer handles message receiving operations
type Consumer struct {
	BaseConsumer
	consumerCtx context.Context
	cancel      context.CancelFunc
	wg          sync.WaitGroup
}

// 接收消息回调函数
type ReceiveMessageCallback func(mvs []*MessageView, ack AckMessageFunc) error

type MessageView = rocketmq_v5.MessageView

type AckMessageFunc func(mv *rocketmq_v5.MessageView) error

// NewConsumer creates a new Consumer instance
func NewConsumer(parentCtx context.Context, config *Config, topic string) (*Consumer, error) {
	if config.EnableConsoleLog {
		os.Setenv("mq.consoleAppender.enabled", "true")
		rocketmq_v5.ResetLogger()
	}

	consumerConfig := &rocketmq_v5.Config{
		Endpoint:      config.Endpoint,
		ConsumerGroup: config.ConsumerGroup,
	}

	// Add credentials if provided
	consumerConfig.Credentials = &rocketmq_v5_credentials.SessionCredentials{
		AccessKey:    config.AccessKey,
		AccessSecret: config.SecretKey,
	}

	// Prepare subscription expressions
	subExpr := config.ConsumerSubscriptionExpr
	if subExpr == nil {
		subExpr = rocketmq_v5.SUB_ALL
	}

	consumer, err := rocketmq_v5.NewSimpleConsumer(
		consumerConfig,
		rocketmq_v5.WithAwaitDuration(config.ConsumerAwaitDuration),
		rocketmq_v5.WithSubscriptionExpressions(map[string]*rocketmq_v5.FilterExpression{
			topic: subExpr,
		}),
	)

	if err != nil {
		return nil, fmt.Errorf("failed to create consumer: %w", err)
	}

	ctx, cancel := context.WithCancel(parentCtx)

	return &Consumer{
		BaseConsumer: BaseConsumer{
			consumer: &consumer,
			config:   config,
			topic:    topic,
			started:  false,
		},
		consumerCtx: ctx,
		cancel:      cancel,
	}, nil
}

// Start initializes the consumer
func (c *Consumer) Start() error {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.started {
		return nil
	}

	err := (*c.consumer).Start()
	if err != nil {
		return fmt.Errorf("failed to start consumer: %w", err)
	}

	// Subscribe to the topic
	err = (*c.consumer).Subscribe(c.topic, c.config.ConsumerSubscriptionExpr)
	if err != nil {
		(*c.consumer).GracefulStop()
		return fmt.Errorf("failed to subscribe to topic: %w", err)
	}

	c.started = true
	return nil
}

// Stop gracefully stops the consumer
func (c *Consumer) Stop() {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if !c.started {
		return
	}

	slog.InfoContext(c.consumerCtx, "Stopping consumer...")

	// Cancel any ongoing receive operations
	c.cancel()

	// Wait for all goroutines to finish
	c.wg.Wait()

	(*c.consumer).GracefulStop()
	c.started = false
}

// ReceiveMessages receives a batch of messages once
func (c *Consumer) ReceiveMessages(ctx context.Context) ([]*rocketmq_v5.MessageView, error) {
	if !c.started {
		if err := c.Start(); err != nil {
			return nil, err
		}
	}

	return (*c.consumer).Receive(ctx, c.config.ConsumerMaxMessageNum, c.config.ConsumerInvisibleDuration)
}

// AckMessage acknowledges that a message has been processed
func (c *Consumer) AckMessage(ctx context.Context, msg *rocketmq_v5.MessageView) error {
	return (*c.consumer).Ack(ctx, msg)
}

/*
开始监听消息

@concurrent 并发数

@interval 接收消息的速率

@callback 接收消息回调函数
*/
func (c *Consumer) StartListening(concurrent int, interval time.Duration, callback ReceiveMessageCallback) error {
	if !c.started {
		if err := c.Start(); err != nil {
			return err
		}
	}

	for i := 0; i < concurrent; i++ {
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			c.receiveLoop(i, interval, callback)
		}()
	}
	c.wg.Wait()

	return nil
}

func (c *Consumer) ChangeInvisibleDuration(messageView *MessageView, invisibleDuration time.Duration) error {
	return (*c.consumer).ChangeInvisibleDuration(messageView, invisibleDuration)
}

func (c *Consumer) ChangeInvisibleDurationAsync(messageView *MessageView, invisibleDuration time.Duration) {
	(*c.consumer).ChangeInvisibleDurationAsync(messageView, invisibleDuration)
}

// receiveLoop continuously receives and processes messages until stopped
func (c *Consumer) receiveLoop(loopIndex int, interval time.Duration, callback ReceiveMessageCallback) {
	if interval <= time.Millisecond {
		// 最小1毫秒，防止CPU占用过高
		interval = time.Millisecond
	}

	ctx, cancel := context.WithCancel(c.consumerCtx)
	defer func() {
		slog.DebugContext(ctx, "receiveLoop %d stopped", loopIndex)
		cancel()
	}()

	slog.DebugContext(ctx, "receiveLoop %d started", loopIndex)
	for {
		select {
		case <-c.consumerCtx.Done():
			// Context was cancelled, exit the loop
			return
		default:
			// Continue processing
		}

		// Receive messages
		mvs, err := (*c.consumer).Receive(ctx, c.config.ConsumerMaxMessageNum, c.config.ConsumerInvisibleDuration)

		if err != nil {
			// Check if context was cancelled
			if ctx.Err() != nil {
				slog.ErrorContext(ctx, "receiveLoop %d context error: %v", loopIndex, err)
				return
			}

			// Log the error and continue
			if strings.Contains(err.Error(), "CODE: MESSAGE_NOT_FOUND") {
				// 消息未找到，可能是没有消息或消息已经被消费，直接跳过
				time.Sleep(interval)
				continue
			}

			slog.ErrorContext(ctx, "receiveLoop %d error receiving messages: %v", loopIndex, err)
			// 消费出错后10秒后再处理
			time.Sleep(time.Second * 10)
			continue
		}

		err = protectCallback(callback)(mvs, func(mv *rocketmq_v5.MessageView) error {
			return (*c.consumer).Ack(ctx, mv)
		})
		if err != nil {
			slog.ErrorContext(ctx, "receiveLoop %d error processing messages: %v", loopIndex, err)
			// 消费出错后10秒后再处理
			time.Sleep(time.Second * 10)
			continue
		}

		// Short sleep to avoid tight loop if no messages
		time.Sleep(interval)
	}
}

func protectCallback(callback ReceiveMessageCallback) ReceiveMessageCallback {
	return func(mvs []*MessageView, ack AckMessageFunc) error {
		defer func() {
			if r := recover(); r != nil {
				slog.ErrorContext(context.Background(), "Panic occurred: %v", r)
			}
		}()
		return callback(mvs, ack)
	}
}
