//go:build resume

package main

import (
	"net/http"
	"time"

	"github.com/DiamondGo/pollmux"
)

const haveResume = true

func enableResume(cfg *pollmux.ServerConfig, on bool, grace time.Duration) {
	cfg.EnableResume = on
	cfg.ResumeGrace = grace
}

func routeResume(mux *http.ServeMux, p string, st *pollmux.SessionStore, cfg pollmux.ServerConfig, h pollmux.Hooks) {
	mux.Handle("POST "+p+"/{id}/resume", pollmux.ResumeHandler(st, cfg, h))
}

func preferResume(c *pollmux.Connector, on bool) error {
	c.PreferResume = on
	return nil
}
