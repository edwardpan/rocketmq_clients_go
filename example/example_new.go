/*
 * Example usage of Simple RocketMQ Clients for Go
 * This example demonstrates the new API design with specialized producers
 */

package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/edwardpan/rocketmq-clients/golang/v5"

	rocketmq "github.com/edwardpan/rocketmq_clients_go"
)

const (
	GroupName = "test-group"
	Endpoint  = "192.168.0.240:8081"
	AccessKey = "your-access-key"
	SecretKey = "your-secret-key"
)

// 不同类型消息的Topic
const (
	NormalTopic      = "test-normal"
	AsyncTopic       = "test-async"
	DelayTopic       = "test-delay"
	FifoTopic        = "test-fifo"
	TransactionTopic = "test-transaction"
)

func main() {
	// Create a context that can be cancelled
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Setup signal handling for graceful shutdown
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	// Create a wait group to wait for all goroutines to finish
	var wg sync.WaitGroup

	// Example 1: Different types of producers
	wg.Add(1)
	go func() {
		defer wg.Done()
		runProducerExamples(ctx)
	}()

	// Example 2: Consumer receiving messages
	wg.Add(1)
	go func() {
		defer wg.Done()
		runConsumerExample(ctx)
	}()

	// Wait for termination signal
	<-sigCh
	log.Println("Received termination signal, shutting down...")

	// Cancel the context to signal all goroutines to stop
	cancel()

	// Wait for all goroutines to finish
	wg.Wait()
	log.Println("All goroutines have finished, exiting.")
}

func runProducerExamples(ctx context.Context) {
	// Create a base configuration
	config := rocketmq.DefaultConfig(Endpoint, GroupName)
	config.AccessKey = AccessKey
	config.SecretKey = SecretKey
	config.EnableConsoleLog = true

	// Example 1: Normal Producer
	for i := 0; i < 100; i++ {
		runNormalProducerExample(ctx, config)
	}

	// // Example 2: Async Producer
	// runAsyncProducerExample(ctx, config)

	// // Example 3: Delay Producer
	// runDelayProducerExample(ctx, config)

	// Example 4: FIFO Producer
	runFifoProducerExample(ctx, config)

	// // Example 5: Transaction Producer
	// runTransactionProducerExample(ctx, config)

	log.Println("All producer examples completed")
}

func runNormalProducerExample(ctx context.Context, config *rocketmq.Config) {
	log.Println("Running Normal Producer Example...")

	// Create a normal producer
	producer, err := rocketmq.NewProducerNormal(config, NormalTopic)
	if err != nil {
		log.Printf("Failed to create normal producer: %v", err)
		return
	}

	// Start the producer
	if err := producer.Start(); err != nil {
		log.Printf("Failed to start normal producer: %v", err)
		return
	}

	// Ensure the producer is stopped when we're done
	defer producer.Stop()

	// Create and send a message
	msg := producer.NewMessageWithKeysAndTag([]byte("This is a normal message"), "tag1", "key1", "key2")
	resp, err := producer.Send(ctx, msg)
	if err != nil {
		log.Printf("Failed to send normal message: %v", err)
	} else {
		log.Printf("Normal message sent successfully: %v", resp)
	}
}

func runAsyncProducerExample(ctx context.Context, config *rocketmq.Config) {
	log.Println("Running Async Producer Example...")

	// Create an async producer
	producer, err := rocketmq.NewProducerAsync(config, AsyncTopic)
	if err != nil {
		log.Printf("Failed to create async producer: %v", err)
		return
	}

	// Start the producer
	if err := producer.Start(); err != nil {
		log.Printf("Failed to start async producer: %v", err)
		return
	}

	// Ensure the producer is stopped when we're done
	defer producer.Stop()

	// Create and send a message asynchronously
	msg := producer.NewMessageWithTag([]byte("This is an async message"), "async")

	err = producer.SendAsync(ctx, msg, func(ctx context.Context, resp []*rocketmq.SendResponse, err error) {
		if err != nil {
			log.Printf("Async message failed: %v", err)
		} else {
			log.Printf("Async message sent successfully: %v", resp)
		}
	})

	if err != nil {
		log.Printf("Failed to send async message: %v", err)
	}

	// Wait a moment for the async callback to complete
	time.Sleep(time.Second * 2)
}

func runDelayProducerExample(ctx context.Context, config *rocketmq.Config) {
	log.Println("Running Delay Producer Example...")

	// Create a delay producer
	producer, err := rocketmq.NewProducerDelay(config, DelayTopic)
	if err != nil {
		log.Printf("Failed to create delay producer: %v", err)
		return
	}

	// Start the producer
	if err := producer.Start(); err != nil {
		log.Printf("Failed to start delay producer: %v", err)
		return
	}

	// Ensure the producer is stopped when we're done
	defer producer.Stop()

	// Create and send a delayed message (deliver after 10 seconds)
	msg := producer.NewMessageWithTag([]byte("This is a delayed message"), "delayed")

	resp, err := producer.SendWithDelay(ctx, msg, time.Second*10)
	if err != nil {
		log.Printf("Failed to send delay message: %v", err)
	} else {
		log.Printf("Delay message sent successfully: %v", resp)
	}
}

func runFifoProducerExample(ctx context.Context, config *rocketmq.Config) {
	log.Println("Running FIFO Producer Example...")

	// Create a FIFO producer with a default group
	producer, err := rocketmq.NewProducerFIFO(config, FifoTopic, "order-group-1")
	if err != nil {
		log.Printf("Failed to create FIFO producer: %v", err)
		return
	}

	// Start the producer
	if err := producer.Start(); err != nil {
		log.Printf("Failed to start FIFO producer: %v", err)
		return
	}

	// Ensure the producer is stopped when we're done
	defer producer.Stop()

	// Example 1: Send a message using the default group
	msg1 := producer.NewMessageWithTag([]byte("This is a FIFO message with default group"), "fifo-default")

	resp1, err := producer.Send(ctx, msg1)
	if err != nil {
		log.Printf("Failed to send FIFO message with default group: %v", err)
	} else {
		log.Printf("FIFO message with default group sent successfully: %v", resp1)
	}

	// Example 2: Send a message with a specific group
	msg2 := producer.NewMessageWithTag([]byte("This is a FIFO message with specific group"), "fifo-specific")

	resp2, err := producer.SendInGroup(ctx, msg2, "order-group-2")
	if err != nil {
		log.Printf("Failed to send FIFO message with specific group: %v", err)
	} else {
		log.Printf("FIFO message with specific group sent successfully: %v", resp2)
	}
}

func runTransactionProducerExample(ctx context.Context, config *rocketmq.Config) {
	log.Println("Running Transaction Producer Example...")

	// Create a transaction checker
	checker := &golang.TransactionChecker{
		Check: func(msg *golang.MessageView) golang.TransactionResolution {
			log.Printf("Checking transaction for message: %s", msg.GetMessageId())
			return golang.COMMIT
		},
	}

	// Create a transaction producer
	producer, err := rocketmq.NewProducerTransaction(config, TransactionTopic, checker)
	if err != nil {
		log.Printf("Failed to create transaction producer: %v", err)
		return
	}

	// Start the producer
	if err := producer.Start(); err != nil {
		log.Printf("Failed to start transaction producer: %v", err)
		return
	}

	// Ensure the producer is stopped when we're done
	defer producer.Stop()

	// Example 1: Send a message with manual transaction control
	msg1 := producer.NewMessageWithTag([]byte("This is a transaction message with manual control"), "transaction-manual")

	// Begin a transaction
	tx := producer.BeginTransaction()

	// Send the message with the transaction
	resp1, err := producer.SendWithTransaction(ctx, msg1, tx)
	if err != nil {
		log.Printf("Failed to send transaction message: %v", err)
	} else {
		log.Printf("Transaction message sent successfully: %v", resp1)

		// Commit the transaction
		if err := tx.Commit(); err != nil {
			log.Printf("Failed to commit transaction: %v", err)
		} else {
			log.Printf("Transaction committed successfully")
		}
	}

	// Example 2: Send a message with auto-commit
	msg2 := producer.NewMessageWithTag([]byte("This is a transaction message with auto-commit"), "transaction-auto")

	resp2, err := producer.SendWithAutoCommit(ctx, msg2)
	if err != nil {
		log.Printf("Failed to send auto-commit transaction message: %v", err)
	} else {
		log.Printf("Auto-commit transaction message sent successfully: %v", resp2)
	}
}

func runConsumerExample(ctx context.Context) {
	log.Println("Running Consumer Example...")

	// Create a configuration
	config := rocketmq.DefaultConfig(Endpoint, GroupName)
	config.AccessKey = AccessKey
	config.SecretKey = SecretKey
	config.EnableConsoleLog = true

	// Create a consumer for the normal topic
	consumer, err := rocketmq.NewConsumer(ctx, config, NormalTopic)
	if err != nil {
		log.Fatalf("Failed to create consumer: %v", err)
	}

	// Example 1: Receive messages once
	if err := consumer.Start(); err != nil {
		log.Fatalf("Failed to start consumer: %v", err)
	}

	// Ensure the consumer is stopped when we're done
	defer consumer.Stop()

	// Create a timeout context for the receive operation
	receiveCtx, cancel := context.WithTimeout(ctx, time.Second*5)
	defer cancel()

	// Receive messages once
	messages, err := consumer.ReceiveMessages(receiveCtx)
	if err != nil {
		log.Printf("Failed to receive messages: %v", err)
	} else {
		log.Printf("Received %d messages", len(messages))

		// Process each message
		for _, msg := range messages {
			log.Printf("Message: ID=%s, Topic=%s, Tag=%s, Body=%s",
				msg.GetMessageId(), msg.GetTopic(), *msg.GetTag(), string(msg.GetBody()))

			// Acknowledge the message
			if err := consumer.AckMessage(ctx, msg); err != nil {
				log.Printf("Failed to acknowledge message: %v", err)
			}
		}
	}

	// log.Printf("开始监听消息: %s", NormalTopic)
	// // Example 2: Start continuous message processing with a callback
	// err = consumer.StartListening(4, time.Millisecond*200, func(mvs []*golang.MessageView, ack rocketmq.AckMessageFunc) error {
	// 	for _, m := range mvs {
	// 		log.Printf("Callback received message: ID=%s, Topic=%s, Tag=%s, Body=%s",
	// 			m.GetMessageId(), m.GetTopic(), *m.GetTag(), string(m.GetBody()))
	// 		ack(m)
	// 	}

	// 	// Process the message here
	// 	// Return an error if processing fails
	// 	return nil
	// })
	// if err != nil {
	// 	log.Printf("Failed to start listening: %v", err)
	// }

	// Wait for context cancellation (shutdown signal)
	<-ctx.Done()
	log.Println("Consumer example completed")
}
