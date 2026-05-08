package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/redis/go-redis/v9"
)

// fake in-memory DB
var orders = map[int]Order{
	1: {ID: 1, Item: "pizza", Price: 500, Status: "new"},
	2: {ID: 2, Item: "burger", Price: 300, Status: "new"},
	3: {ID: 3, Item: "sushi", Price: 800, Status: "new"},
}

type Order struct {
	ID     int     `json:"id"`
	Item   string  `json:"item"`
	Price  float64 `json:"price"`
	Status string  `json:"status"`
}

var rdb *redis.Client

func main() {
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

	// declare queue
	q, err := ch.QueueDeclare("orders", true, false, false, false, nil)
	if err != nil {
		log.Fatal("queue declare error:", err)
	}

	// routes
	http.HandleFunc("/orders/", orderHandler(ch, q))
	http.HandleFunc("/orders", listOrdersHandler)

	port := ":8081"
	log.Println("order-service running on", port)
	log.Fatal(http.ListenAndServe(port, nil))
}

// GET /orders/1 — get order with cache
// PUT /orders/1?status=paid — update status + invalidate cache
func orderHandler(ch *amqp.Channel, q amqp.Queue) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		idStr := r.URL.Path[len("/orders/"):]
		id, err := strconv.Atoi(idStr)
		if err != nil {
			http.Error(w, "bad id", 400)
			return
		}

		if r.Method == http.MethodGet {
			getOrder(w, id)
			return
		}

		if r.Method == http.MethodPut {
			updateOrder(w, r, ch, q, id)
			return
		}

		http.Error(w, "method not allowed", 405)
	}
}

// cache-aside: check redis first, then fake DB
func getOrder(w http.ResponseWriter, id int) {
	ctx := context.Background()
	cacheKey := fmt.Sprintf("order:%d", id)

	// check cache
	cached, err := rdb.Get(ctx, cacheKey).Result()
	if err == nil {
		// cache hit
		log.Println("cache hit:", cacheKey)
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(cached))
		return
	}

	// cache miss — get from fake DB
	order, ok := orders[id]
	if !ok {
		http.Error(w, "order not found", 404)
		return
	}

	// save to redis
	data, _ := json.Marshal(order)
	ttl := parseTTL(getEnv("CACHE_TTL", "5m"))
	rdb.Set(ctx, cacheKey, data, ttl)
	log.Println("saved to cache:", cacheKey)

	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

// update order status + invalidate cache
func updateOrder(w http.ResponseWriter, r *http.Request, ch *amqp.Channel, q amqp.Queue, id int) {
	status := r.URL.Query().Get("status")
	if status == "" {
		http.Error(w, "status required", 400)
		return
	}

	order, ok := orders[id]
	if !ok {
		http.Error(w, "order not found", 404)
		return
	}

	order.Status = status
	orders[id] = order

	// invalidate cache
	ctx := context.Background()
	cacheKey := fmt.Sprintf("order:%d", id)
	rdb.Del(ctx, cacheKey)
	log.Println("cache invalidated:", cacheKey)

	// publish event to rabbitmq
	body, _ := json.Marshal(map[string]interface{}{
		"order_id": id,
		"status":   status,
	})
	ch.Publish("", q.Name, false, false, amqp.Publishing{
		ContentType: "application/json",
		Body:        body,
	})
	log.Println("published event:", string(body))

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(order)
}

// list all orders
func listOrdersHandler(w http.ResponseWriter, r *http.Request) {
	var list []Order
	for _, o := range orders {
		list = append(list, o)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(list)
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func parseTTL(s string) time.Duration {
	d, err := time.ParseDuration(s)
	if err != nil {
		return 5 * time.Minute
	}
	return d
}
