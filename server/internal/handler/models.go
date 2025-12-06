package handler

type createMessageRequest struct {
	Channel string `json:"channel"`
	Input   string `json:"input"`
}
