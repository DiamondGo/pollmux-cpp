//go:build resume

package main

import (
	"net/http"

	"github.com/DiamondGo/pollmux"
)

const haveResume = true

func enableResume(cfg *pollmux.ServerConfig, on bool) { cfg.EnableResume = on }

func routeResume(mux *http.ServeMux, p string, st *pollmux.SessionStore, cfg pollmux.ServerConfig, h pollmux.Hooks) {
	mux.Handle("POST "+p+"/{id}/resume", pollmux.ResumeHandler(st, cfg, h))
}

func preferResume(c *pollmux.Connector, on bool) error {
	c.PreferResume = on
	return nil
}
