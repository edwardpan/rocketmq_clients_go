# Simple RocketMQ Clients for Go

这个工具包提供了一个简单易用的RocketMQ客户端API，进行消息发送和接收操作。

## 功能特点

- 简化的API接口，易于配置和使用
- 支持多种消息类型：普通消息、异步消息、延迟消息、顺序消息和事务消息
- 提供两种消息接收模式：单次接收和持续监听（回调处理）
- 优雅的启动和关闭处理
- 完整的错误处理和日志记录

## 配置选项

```go
// Config holds the configuration for RocketMQ clients
type Config struct {
	// Required parameters
	Endpoint      string
	ConsumerGroup string
	Topic         string

	// Authentication parameters
	AccessKey string
	SecretKey string

	// Optional parameters with defaults
	AwaitDuration      time.Duration // Default: 5s
	MaxMessageNum      int32         // Default: 16
	InvisibleDuration  time.Duration // Default: 20s
	EnableConsoleLog   bool          // Default: false
	MessageTags        []string      // Default: empty (no tags filter)
	SubscriptionExpr   *golang.FilterExpression // Default: SUB_ALL
}
```

## 消息类型

工具包支持以下消息类型：

- `NormalMessage`: 普通消息，同步发送
- `AsyncMessage`: 异步消息，通过回调函数处理发送结果
- `DelayMessage`: 延迟消息，在指定的延迟时间后投递
- `FifoMessage`: 顺序消息，确保同一消息组内的消息按顺序消费
- `TransactionMessage`: 事务消息，支持分布式事务

## 使用示例

### 创建生产者

```go
// 创建默认配置
config := rocketmq.DefaultConfig("localhost:8081", "my-group", "my-topic")
config.AccessKey = "your-access-key"
config.SecretKey = "your-secret-key"
config.EnableConsoleLog = true

// 创建生产者
producer, err := rocketmq.NewProducer(config)
if err != nil {
    log.Fatalf("Failed to create producer: %v", err)
}

// 启动生产者
if err := producer.Start(); err != nil {
    log.Fatalf("Failed to start producer: %v", err)
}

// 确保生产者在使用完毕后停止
defer producer.Stop()
```

### 发送不同类型的消息

```go
// 创建消息
msg := producer.CreateMessage([]byte("Hello, RocketMQ!"))
msg.SetKeys("key1", "key2") // 设置消息键
msg.SetTag("tag1")         // 设置消息标签

// 1. 发送普通消息
resp, err := producer.SendMessage(ctx, msg, rocketmq.NormalMessage)

// 2. 发送延迟消息（10秒后投递）
resp, err = producer.SendMessage(ctx, msg, rocketmq.DelayMessage, time.Second*10)

// 3. 发送顺序消息
resp, err = producer.SendMessage(ctx, msg, rocketmq.FifoMessage, "order-group-1")

// 4. 发送异步消息
_, err = producer.SendMessage(ctx, msg, rocketmq.AsyncMessage, func(ctx context.Context, resp []*golang.SendReceipt, err error) {
    // 处理发送结果
})

// 5. 发送事务消息
tx := producer.BeginTransaction()
resp, err = producer.SendMessage(ctx, msg, rocketmq.TransactionMessage, tx)
// 提交事务
tx.Commit()
// 或回滚事务
// tx.Rollback()

// 6. 发送自动提交的事务消息
resp, err = producer.SendMessage(ctx, msg, rocketmq.TransactionMessage, nil, true)
```

### 创建消费者

```go
// 创建默认配置
config := rocketmq.DefaultConfig("localhost:8081", "my-group", "my-topic")
config.AccessKey = "your-access-key"
config.SecretKey = "your-secret-key"
config.EnableConsoleLog = true

// 创建消费者
consumer, err := rocketmq.NewConsumer(config)
if err != nil {
    log.Fatalf("Failed to create consumer: %v", err)
}

// 启动消费者
if err := consumer.Start(); err != nil {
    log.Fatalf("Failed to start consumer: %v", err)
}

// 确保消费者在使用完毕后停止
defer consumer.Stop()
```

### 接收消息

#### 方式1：单次接收

```go
// 创建超时上下文
receiveCtx, cancel := context.WithTimeout(ctx, time.Second*5)
defer cancel()

// 接收消息
messages, err := consumer.ReceiveMessages(receiveCtx)
if err != nil {
    log.Printf("Failed to receive messages: %v", err)
} else {
    // 处理消息
    for _, msg := range messages {
        log.Printf("Received message: %s", string(msg.GetBody()))
        
        // 确认消息已处理
        if err := consumer.AckMessage(ctx, msg); err != nil {
            log.Printf("Failed to acknowledge message: %v", err)
        }
    }
}
```

#### 方式2：持续监听（回调处理）

```go
// 启动持续监听
if err := consumer.StartListening(func(msg *golang.MessageView) error {
    // 处理消息
    log.Printf("Received message: %s", string(msg.GetBody()))
    
    // 返回nil表示处理成功，返回error表示处理失败
    return nil
}); err != nil {
    log.Printf("Failed to start listening: %v", err)
}

// 监听会在后台持续运行，直到调用consumer.Stop()
// 可以使用信号处理来优雅地停止
sigCh := make(chan os.Signal, 1)
signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
<-sigCh

// 停止消费者
consumer.Stop()
```

## 事务消息处理

### 创建事务检查器

```go
checker := &golang.TransactionChecker{
    Check: func(msg *golang.MessageView) golang.TransactionResolution {
        // 实现事务检查逻辑
        // 返回 golang.COMMIT, golang.ROLLBACK 或 golang.UNKNOWN
        return golang.COMMIT
    },
}

// 创建事务生产者
producer, err := rocketmq.NewTransactionProducer(config, checker)
```

## 注意事项

1. 确保在应用程序退出前调用 `producer.Stop()` 和 `consumer.Stop()` 以优雅地关闭连接。
2. 事务消息需要实现适当的事务检查逻辑，以处理未完成的事务。
3. 使用顺序消息时，确保同一组的消息使用相同的消息组标识。
4. 延迟消息的延迟时间应该合理设置，过长的延迟可能导致消息丢失。

## 依赖

- github.com/edwardpan/rocketmq-clients/golang/v5