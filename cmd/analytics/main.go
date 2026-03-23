package main

import (
	"context"
	"fmt"
	"log"
	"realtime-analytics/internal/metrics"
	"realtime-analytics/internal/websocket"

	"github.com/segmentio/kafka-go"
)

func main() {
	go websocket.ServeDashboard()

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "events",
		GroupID: "analytics-group",
	})
	defer func() {
		if err := r.Close(); err != nil {
			log.Println("Failed to close reader:", err)
		}
	}()
	defer r.Close()

	fmt.Println("Analytics service started...")

	for {
		m, err := r.ReadMessage(context.Background())
		if err != nil {
			log.Println("Error reading message:", err)
			continue
		}

		metrics.ProcessEvent(m.Value)
	}

}
