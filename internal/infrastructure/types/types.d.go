package types

import (
	"github.com/gofiber/fiber/v2"
)

type HandlerModule struct {
	Handler fiber.Handler // Cambiamos a http.HandlerFunc
	Route   string
	Method  string // Cambiamos a string
	// Middlewares corren antes del Handler y en este orden (auth, rate limit...).
	Middlewares []fiber.Handler
}

type SliceHandlers struct {
	Prefix string
	Routes []HandlerModule
}

type GlobalHandlers []SliceHandlers

type HandlersStore struct {
	Handlers []SliceHandlers
}

func NewHandlersStore() *HandlersStore {
	return &HandlersStore{}
}
