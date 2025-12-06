package main

import (
	"context"
	"flag"
	"log"
	"net/http"

	"github.com/mieltn/chat-centrifuge/server/internal/handler"
	"github.com/mieltn/chat-centrifuge/server/internal/service/realtime"
)

var (
	port = flag.String("port", ":8080", "Port to listen on")
)

func main() {
	flag.Parse()

	realtimeService := realtime.New()
	if err := realtimeService.Start(context.Background()); err != nil {
		panic(err)
	}
	defer realtimeService.Stop()

	hndl := handler.New(realtimeService)

	if err := http.ListenAndServe(*port, corsMiddleware(hndl)); err != nil {
		log.Println(err)
	}
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusOK)
			return
		}

		next.ServeHTTP(w, r)
	})
}
