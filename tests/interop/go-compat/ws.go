//go:build ws

package main

import (
	"net/http"

	"github.com/DiamondGo/pollmux"
)

const haveWebSocket = true

func enableWebSocket(cfg *pollmux.ServerConfig, on bool) { cfg.EnableWebSocket = on }

func routeWebSocket(mux *http.ServeMux, p string, st *pollmux.SessionStore, cfg pollmux.ServerConfig, h pollmux.Hooks) {
	mux.Handle("GET "+p+"/{id}/ws", pollmux.WebSocketHandler(st, cfg, h))
}

func preferWebSocket(c *pollmux.Connector, on bool) error {
	c.PreferWebSocket = on
	return nil
}
