package main

import (
	"context"
	"encoding/json"
	"log"

	"github.com/segmentio/kafka-go"
)

type KafkaMessage struct {
	UserID  string `json:"user_id"`
	Message string `json:"message"`
}

func main() {
	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers:  []string{"localhost:9094"},
		Topic:    "notifications",
		Balancer: &kafka.Hash{}, // PARTISI OTOMATIS BY KEY
	})

	msg := KafkaMessage{
		UserID:  "125",
		Message: "Pesananmu sedang diproses, Bang!",
	}

	payload, _ := json.Marshal(msg)

	err := writer.WriteMessages(context.Background(),
		kafka.Message{
			Key:   []byte(msg.UserID), // <— INI YANG BIKIN PARTISI OTOMATIS
			Value: payload,
		},
	)

	if err != nil {
		log.Println("Error:", err)
	}

	log.Println("Message sent!")
}
