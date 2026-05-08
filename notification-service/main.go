package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/redis/go-redis/v9"
)

// adapter interface
type EmailSender interface {
	Send(to, message string) error
}

// mock sender — simulates latency and random errors
type MockSender struct{}

func (m *MockSender) Send(to, message string) error {
	time.Sleep(100 * time.Millisecond) // fake latency
	if rand.Intn(5) == 0 {             // ~20% chance of error
		return fmt.Errorf("mock send failed")
	}
	log.Println("[MockSender] sent to:", to, "msg:", message)
	return nil
}

// real sender — fake implementation, no real SMTP
type RealSender struct{}

func (r *RealSender) Send(to, message string) error {
	log.Println("[RealSender] sent to:", to, "msg:", message)
	return nil
}

var rdb *redis.Client
var sender EmailSender

func main() {
	rand.Seed(time.Now().UnixNano())

	// pick provider from env
	mode := getEnv("PROVIDER_MODE", "mock")
	if mode == "real" {
		sender = &RealSender{}
	} else {
		sender = &MockSender{}
	}
	log.Println("provider mode:", mode)

	// connect to redis
	rdb = redis.NewClient(&redis.Options{
		Addr: getEnv("REDIS_ADDR", "redis:6379"),
	})
	// wait for redis
	for i := 0; i < 10; i++ {
		_, err := rdb.Ping(context.Background()).Result()
		if err == nil {
			break
		}
		log.Println("waiting for redis...")
		time.Sleep(2 * time.Second)
	}

	// connect to rabbitmq with retry
	var conn *amqp.Connection
	var err error
	rabbitURL := getEnv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
	for i := 0; i < 10; i++ {
		conn, err = amqp.Dial(rabbitURL)
		if err == nil {
			break
		}
		log.Println("waiting for rabbitmq...")
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		log.Fatal("rabbitmq connect error:", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatal("rabbitmq channel error:", err)
	}
	defer ch.Close()

	// declare payments queue
	q, err := ch.QueueDeclare("payments", true, false, false, false, nil)
	if err != nil {
		log.Fatal("queue declare error:", err)
	}

	// start consuming
	msgs, err := ch.Consume(q.Name, "", true, false, false, false, nil)
	if err != nil {
		log.Fatal("consume error:", err)
	}

	log.Println("notification worker started, waiting for messages...")

	// background worker — process messages
	for msg := range msgs {
		go handleMessage(msg)
	}
}

// process incoming payment event
func handleMessage(msg amqp.Delivery) {
	var event struct {
		PaymentID string `json:"payment_id"`
		OrderID   int    `json:"order_id"`
		Amount    int    `json:"amount"`
		Status    string `json:"status"`
	}
	if err := json.Unmarshal(msg.Body, &event); err != nil {
		log.Println("bad message:", err)
		return
	}

	log.Printf("got event: payment_id=%s order_id=%d status=%s", event.PaymentID, event.OrderID, event.Status)

	ctx := context.Background()

	// idempotency check — skip if already processed
	idempKey := "payment:" + event.PaymentID
	exists, _ := rdb.Exists(ctx, idempKey).Result()
	if exists == 1 {
		log.Println("already processed, skipping:", idempKey)
		return
	}

	// try to send email with retries
	email := "customer@example.com"
	message := fmt.Sprintf("Payment %s for order #%d: %s", event.PaymentID, event.OrderID, event.Status)
	err := sendWithRetry(email, message)

	if err != nil {
		log.Println("all retries failed for payment", event.PaymentID)
		return
	}

	// mark as processed in redis (idempotency)
	rdb.Set(ctx, idempKey, "sent", 0)
	log.Println("marked as sent:", idempKey)
}

// retry with exponential backoff
func sendWithRetry(to, message string) error {
	maxRetries := 3
	backoffs := []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second}

	err := sender.Send(to, message)
	if err == nil {
		return nil // success
	}

	for i := 0; i < maxRetries; i++ {
		log.Printf("retry %d after %v", i+1, backoffs[i])
		time.Sleep(backoffs[i])

		err = sender.Send(to, message)
		if err == nil {
			return nil // success on retry
		}
	}

	return err
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
