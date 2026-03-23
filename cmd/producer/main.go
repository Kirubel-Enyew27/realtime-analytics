package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"realtime-analytics/internal/models"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	w := kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "events",
	})
	defer func() {
		if err := w.Close(); err != nil {
			log.Println("Failed to close writer:", err)
		}
	}()
	defer w.Close()

	rand.Seed(time.Now().UnixNano())
	for {
		event := models.Event{
			ID:        fmt.Sprintf("%d", rand.Intn(1000000)),
			Type:      "purchase",
			Value:     rand.Float64() * 100,
			CreatedAt: time.Now(),
		}

		b, _ := json.Marshal(event)
		err := w.WriteMessages(context.Background(), kafka.Message{
			Key:   []byte(event.ID),
			Value: b,
		})
		if err != nil {
			log.Println("Failed to write message:", err)
		}

		// time.Sleep(1 * time.Second)
	}
}
