package main

import (
	"context"
	"github.com/segmentio/kafka-go"
	"log"
)

func main() {
	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers:  []string{"localhost:9094"},
		Topic:    "notifications",
		Balancer: &kafka.LeastBytes{},
	})

	err := writer.WriteMessages(context.Background(),
		kafka.Message{
			Key:   []byte("order"),
			Value: []byte("Pesanan baru masuk bro 2!"),
		},
	)

	if err != nil {
		log.Fatal("failed to write message:", err)
	}

	log.Println("Message sent!")
}
