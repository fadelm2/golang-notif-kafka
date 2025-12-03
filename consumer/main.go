package main

import (
	"context"
	"encoding/json"
	"github.com/gorilla/websocket"
	"github.com/segmentio/kafka-go"
	"log"
	"net/http"
	"sync"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

// map user_id -> []connections
var clients = make(map[string][]*websocket.Conn)
var mu sync.Mutex

type KafkaMessage struct {
	UserID  string `json:"user_id"`
	Message string `json:"message"`
}

var broadcast = make(chan KafkaMessage)

func main() {
	go kafkaConsumer()
	go websocketBroadcaster()

	http.HandleFunc("/ws", handleConnections)
	log.Println("WebSocket running at :8089")
	log.Fatal(http.ListenAndServe(":8089", nil))
}

// ---------------- WEBSOCKET --------------------

func handleConnections(w http.ResponseWriter, r *http.Request) {
	userID := r.URL.Query().Get("user_id")
	if userID == "" {
		http.Error(w, "user_id required", http.StatusBadRequest)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("Upgrade error:", err)
		return
	}

	mu.Lock()
	clients[userID] = append(clients[userID], conn)
	mu.Unlock()

	log.Println("User connected:", userID)

	// Listen to disconnect
	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			mu.Lock()
			removeConn(userID, conn)
			mu.Unlock()
			conn.Close()
			log.Println("User disconnected:", userID)
			break
		}
	}
}

func removeConn(userID string, conn *websocket.Conn) {
	list := clients[userID]
	newList := []*websocket.Conn{}
	for _, c := range list {
		if c != conn {
			newList = append(newList, c)
		}
	}
	clients[userID] = newList
}

// ---------------- BROADCASTER --------------------

func websocketBroadcaster() {
	for msg := range broadcast {
		mu.Lock()
		userConns := clients[msg.UserID]

		for _, conn := range userConns {
			err := conn.WriteMessage(websocket.TextMessage, []byte(msg.Message))
			if err != nil {
				removeConn(msg.UserID, conn)
				conn.Close()
			}
		}

		mu.Unlock()
	}
}

// ---------------- KAFKA CONSUMER --------------------

func kafkaConsumer() {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9094"},
		Topic:   "notifications",
		GroupID: "notif-service-group",
	})

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Println("Kafka read error:", err)
			continue
		}

		var data KafkaMessage
		if err := json.Unmarshal(msg.Value, &data); err != nil {
			log.Println("JSON error:", err)
			continue
		}

		log.Println("Received for user", data.UserID, ":", data.Message)

		broadcast <- data
	}
}
