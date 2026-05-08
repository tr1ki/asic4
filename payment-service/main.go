package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

var ch *amqp.Channel

func main() {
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

	ch, err = conn.Channel()
	if err != nil {
		log.Fatal("rabbitmq channel error:", err)
	}
	defer ch.Close()

	// declare payments queue
	_, err = ch.QueueDeclare("payments", true, false, false, false, nil)
	if err != nil {
		log.Fatal("queue declare error:", err)
	}

	http.HandleFunc("/pay", payHandler)

	port := ":8082"
	log.Println("payment-service running on", port)
	log.Fatal(http.ListenAndServe(port, nil))
}

// POST /pay?order_id=1&amount=500
func payHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", 405)
		return
	}

	orderID := r.URL.Query().Get("order_id")
	amount := r.URL.Query().Get("amount")
	if orderID == "" || amount == "" {
		http.Error(w, "order_id and amount required", 400)
		return
	}

	paymentID := "pay-" + orderID

	// publish payment event
	orderIDInt, _ := strconv.Atoi(orderID)
	amountInt, _ := strconv.Atoi(amount)
	event := map[string]interface{}{
		"payment_id": paymentID,
		"order_id":   orderIDInt,
		"amount":     amountInt,
		"status":     "paid",
	}
	body, _ := json.Marshal(event)

	err := ch.Publish("", "payments", false, false, amqp.Publishing{
		ContentType: "application/json",
		Body:        body,
	})
	if err != nil {
		http.Error(w, "publish error", 500)
		return
	}

	log.Println("payment published:", string(body))
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"payment_id":"%s","status":"paid"}`, paymentID)
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
