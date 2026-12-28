//go:build !resume

package main

import (
	"errors"
	"net/http"
	"time"

	"github.com/DiamondGo/pollmux"
)

const haveResume = false

func enableResume(*pollmux.ServerConfig, bool, time.Duration) {}

func routeResume(*http.ServeMux, string, *pollmux.SessionStore, pollmux.ServerConfig, pollmux.Hooks) {
}

func preferResume(_ *pollmux.Connector, on bool) error {
	if on {
		return errors.New("-resume: this release has no resume")
	}
	return nil
}
