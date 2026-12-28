//go:build !ws

package main

import (
	"errors"
	"net/http"

	"github.com/DiamondGo/pollmux"
)

const haveWebSocket = false

func enableWebSocket(*pollmux.ServerConfig, bool) {}

func routeWebSocket(*http.ServeMux, string, *pollmux.SessionStore, pollmux.ServerConfig, pollmux.Hooks) {
}

func preferWebSocket(_ *pollmux.Connector, on bool) error {
	if on {
		return errors.New("-websocket: this release has no WebSocket")
	}
	return nil
}
