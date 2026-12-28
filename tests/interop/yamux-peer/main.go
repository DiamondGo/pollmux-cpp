// yamux-peer runs hashicorp/yamux v0.1.2, configured as pollmux configures
// it, as the yamux server on one TCP connection, for the C++ interop test.
//
// It prints "LISTEN host:port", then on the first connection:
//   - echoes every stream the client opens, half-closing after the echo;
//   - opens a stream, writes 1 MiB, half-closes, and reads it back; if the
//     echo matches it opens another stream carrying "PASS", else "FAIL".
//
// It exits when the session ends.
package main

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"os"
	"time"

	"github.com/hashicorp/yamux"
)

func config() *yamux.Config {
	cfg := yamux.DefaultConfig()
	cfg.EnableKeepAlive = false
	cfg.MaxStreamWindowSize = 256 << 10
	cfg.LogOutput = io.Discard
	return cfg
}

func main() {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("LISTEN %s\n", ln.Addr())
	os.Stdout.Sync()
	ln.(*net.TCPListener).SetDeadline(time.Now().Add(30 * time.Second))
	conn, err := ln.Accept()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	sess, err := yamux.Server(conn, config())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	go func() {
		for {
			st, err := sess.AcceptStream()
			if err != nil {
				return
			}
			go func() {
				io.Copy(st, st)
				st.Close()
			}()
		}
	}()
	go func() {
		verdict := "FAIL"
		defer func() {
			if st, err := sess.OpenStream(); err == nil {
				st.Write([]byte(verdict))
				st.Close()
			}
		}()
		st, err := sess.OpenStream()
		if err != nil {
			return
		}
		data := make([]byte, 1<<20)
		for i := range data {
			data[i] = byte(i * 13)
		}
		go func() {
			st.Write(data)
			st.Close()
		}()
		got, err := io.ReadAll(st)
		if err == nil && bytes.Equal(got, data) {
			verdict = "PASS"
		}
	}()
	<-sess.CloseChan()
}
