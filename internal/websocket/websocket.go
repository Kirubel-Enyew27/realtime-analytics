package websocket

import (
	"log"
	"net/http"
	"realtime-analytics/internal/metrics"
	"time"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

func ServeDashboard() {
	http.Handle("/", http.FileServer(http.Dir("../../dashboard")))
	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Println("Upgrade failed:", err)
			return
		}
		defer conn.Close()

		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()

		for range ticker.C {
			data := metrics.GetSnapshot()
			if err := conn.WriteJSON(data); err != nil {
				log.Println("Write JSON failed:", err)
				break
			}
		}
	})
	log.Println("Websocket server started at :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))

}
