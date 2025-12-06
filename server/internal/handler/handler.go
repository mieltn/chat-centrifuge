package handler

import (
	"encoding/json"
	"github.com/julienschmidt/httprouter"
	"log"
	"net/http"
)

type (
	realtimeService interface {
		GetWebsocketHandler() http.Handler
		Publish(channel, input string) error
	}
)

type handler struct {
	router          *httprouter.Router
	realtimeService realtimeService
}

func New(
	realtimeService realtimeService,
) *handler {
	h := &handler{
		router:          httprouter.New(),
		realtimeService: realtimeService,
	}
	h.router.GET("/api/websocket/connect", h.websocketConnect)
	h.router.POST("/api/messages", h.createMessage)

	return h
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.router.ServeHTTP(w, r)
}

func (h *handler) websocketConnect(w http.ResponseWriter, r *http.Request, _ httprouter.Params) {
	h.realtimeService.GetWebsocketHandler().ServeHTTP(w, r)
}

func (h *handler) createMessage(w http.ResponseWriter, r *http.Request, _ httprouter.Params) {
	// later in app
	// write message to db
	// write message to centrifugo

	var body createMessageRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		log.Println(err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	if err := h.realtimeService.Publish(body.Channel, body.Input); err != nil {
		log.Println(err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	log.Printf("message sent '%s'", body.Input)
	w.WriteHeader(http.StatusOK)
}
