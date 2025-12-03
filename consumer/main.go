package main

import (
	"context"
	"github.com/gorilla/websocket"
	"github.com/segmentio/kafka-go"
	"log"
	"net/http"
	"sync"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true }, // biar tidak CORS WebSocket
}

var clients = make(map[*websocket.Conn]bool)
var mu sync.Mutex
var broadcast = make(chan string)

func main() {
	go kafkaConsumer()
	go websocketBroadcaster()

	http.HandleFunc("/ws", handleConnections)
	log.Println("WebSocket running at :8089")
	log.Fatal(http.ListenAndServe(":8089", nil))
}

// WebSocket connection handler
func handleConnections(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("Upgrade error:", err)
		return
	}

	mu.Lock()
	clients[conn] = true
	mu.Unlock()

	log.Println("Client connected:", conn.RemoteAddr())

	// Listen for disconnect
	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			log.Println("Client disconnected:", conn.RemoteAddr())

			mu.Lock()
			delete(clients, conn)
			mu.Unlock()

			conn.Close()
			break
		}
	}
}

// Broadcast message ke semua client
func websocketBroadcaster() {
	for msg := range broadcast {
		mu.Lock()
		for client := range clients {
			if client == nil {
				delete(clients, client)
				continue
			}

			err := client.WriteMessage(websocket.TextMessage, []byte(msg))
			if err != nil {
				log.Println("WebSocket write error:", err)
				client.Close()
				delete(clients, client)
			}
		}
		mu.Unlock()
	}
}

// Kafka consumer
func kafkaConsumer() {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9094"},
		Topic:   "notifications",
		GroupID: "notif-service",
	})

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Println("Error read:", err)
			continue
		}

		log.Println("Received from Kafka:", string(msg.Value))
		broadcast <- string(msg.Value)
	}
}
