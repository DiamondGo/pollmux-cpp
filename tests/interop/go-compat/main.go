// go-compat builds against any github.com/DiamondGo/pollmux release from
// v0.1.0 on (scripts/go-compat.sh pins it) and plays either side:
//
//	go-compat server [testserver flags]   a pollmux-testserver subset
//	go-compat client -url URL [flags]     echo through a server, print PASS
//
// Build tags enable what the release has: ws (v0.1.4+), resume (v0.2.0+).
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/DiamondGo/pollmux"
	"github.com/hashicorp/yamux"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: go-compat server|client [flags]")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "server":
		server(os.Args[2:])
	case "client":
		if err := client(os.Args[2:]); err != nil {
			fmt.Println("FAIL", err)
			os.Exit(1)
		}
	default:
		fmt.Fprintln(os.Stderr, "usage: go-compat server|client [flags]")
		os.Exit(2)
	}
}

func server(args []string) {
	fs := flag.NewFlagSet("server", flag.ExitOnError)
	var (
		listen    = fs.String("listen", "127.0.0.1:0", "")
		prefix    = fs.String("prefix", "/tunnel", "")
		mode      = fs.String("mode", "yamux-echo", "raw or yamux-echo")
		closeOn   = fs.String("close-on", "", "")
		pollMode  = fs.String("poll-mode", pollmux.PollModeBatch, "")
		websocket = fs.Bool("websocket", false, "")
		resume    = fs.Bool("resume", false, "")
		token     = fs.String("token", "", "")
		pollTO    = fs.Duration("poll-timeout", 0, "")
		sessionTO = fs.Duration("session-timeout", 0, "")
		heartbeat = fs.Duration("heartbeat", 0, "")
		streamMax = fs.Duration("stream-max-duration", 0, "")
		grace     = fs.Duration("resume-grace", 0, "")
		pollBuf   = fs.Int("poll-buffer", 0, "")
		maxSend   = fs.Int("max-send", 0, "")
		_         = fs.String("greeting", "", "unused")
		verbose   = fs.Bool("v", false, "log diagnostics to stderr")
	)
	fs.Parse(args)
	if *websocket && !haveWebSocket {
		fmt.Fprintln(os.Stderr, "-websocket: this release has no WebSocket")
		os.Exit(2)
	}
	if *resume && !haveResume {
		fmt.Fprintln(os.Stderr, "-resume: this release has no resume")
		os.Exit(2)
	}
	cfg := pollmux.ServerConfig{
		PollTimeout:       *pollTO,
		SessionTimeout:    *sessionTO,
		PollMode:          *pollMode,
		HeartbeatInterval: *heartbeat,
		StreamMaxDuration: *streamMax,
		PollBufferSize:    *pollBuf,
		MaxSendBytes:      *maxSend,
	}
	if *verbose {
		cfg.Logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	enableWebSocket(&cfg, *websocket)
	enableResume(&cfg, *resume, *grace)

	var serve func(*pollmux.Session)
	switch *mode {
	case "raw":
		serve = func(s *pollmux.Session) {
			defer s.Close()
			buf := make([]byte, 64<<10)
			for {
				n, err := s.Read(buf)
				if n > 0 {
					if *closeOn != "" && bytes.Contains(buf[:n], []byte(*closeOn)) {
						return
					}
					if _, werr := s.Write(buf[:n]); werr != nil {
						return
					}
				}
				if err != nil {
					return
				}
			}
		}
	case "yamux-echo":
		serve = func(s *pollmux.Session) {
			sess, err := pollmux.ServerSession(s)
			if err != nil {
				s.Close()
				return
			}
			defer sess.Close()
			for {
				st, err := sess.AcceptStream()
				if err != nil {
					return
				}
				go func(st *yamux.Stream) { io.Copy(st, st); st.Close() }(st)
			}
		}
	default:
		fmt.Fprintf(os.Stderr, "unknown -mode %q\n", *mode)
		os.Exit(2)
	}
	hooks := pollmux.Hooks{OnConnect: func(s *pollmux.Session, _ map[string]string) error {
		go serve(s)
		return nil
	}}
	if *token != "" {
		want := "Bearer " + *token
		hooks.Authenticate = func(r *http.Request, _ pollmux.ConnectRequest) (map[string]string, error) {
			if r.Header.Get("Authorization") != want {
				return nil, errors.New("bad token")
			}
			return nil, nil
		}
	}

	store := pollmux.NewSessionStore()
	p := "/" + strings.Trim(*prefix, "/")
	if p == "/" {
		p = ""
	}
	mux := http.NewServeMux()
	mux.Handle("POST "+p+"/connect", pollmux.ConnectHandler(store, cfg, hooks))
	mux.Handle("POST "+p+"/{id}/poll", pollmux.PollHandler(store, cfg, hooks))
	mux.Handle("DELETE "+p+"/{id}", pollmux.DeleteHandler(store, cfg, hooks))
	routeWebSocket(mux, p, store, cfg, hooks)
	routeResume(mux, p, store, cfg, hooks)
	defer pollmux.StartSweeper(store, cfg, hooks)()

	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("LISTEN http://%s\n", ln.Addr())
	srv := &http.Server{Handler: mux}
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
		<-sig
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		srv.Shutdown(ctx)
	}()
	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func pattern(n, seed int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte((i*29 + seed*3) ^ (i >> 10))
	}
	return b
}

// echo writes data through rw while reading it back.
func echo(rw io.ReadWriter, data []byte) error {
	errc := make(chan error, 1)
	go func() {
		var err error
		for at := 0; at < len(data) && err == nil; at += 50000 {
			_, err = rw.Write(data[at:min(at+50000, len(data))])
		}
		errc <- err
	}()
	got := make([]byte, len(data))
	if _, err := io.ReadFull(rw, got); err != nil {
		return fmt.Errorf("read: %w", err)
	}
	if err := <-errc; err != nil {
		return fmt.Errorf("write: %w", err)
	}
	if !bytes.Equal(got, data) {
		return errors.New("echoed bytes differ")
	}
	return nil
}

func client(args []string) error {
	fs := flag.NewFlagSet("client", flag.ExitOnError)
	var (
		url       = fs.String("url", "", "server base URL")
		mode      = fs.String("mode", "raw", "raw or yamux (against yamux-echo)")
		stream    = fs.Bool("stream", false, "prefer streamed directions")
		websocket = fs.Bool("websocket", false, "prefer WebSocket")
		resume    = fs.Bool("resume", false, "prefer resume")
		size      = fs.Int("bytes", 1<<20, "bytes to echo")
		timeout   = fs.Duration("timeout", 60*time.Second, "")
	)
	fs.Parse(args)
	c := &pollmux.Connector{BaseURL: *url, PreferStream: *stream, Meta: map[string]string{"client": "go-compat"}}
	if err := preferWebSocket(c, *websocket); err != nil {
		return err
	}
	if err := preferResume(c, *resume); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	conn, err := c.Connect(ctx)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	done := make(chan error, 1)
	go func() {
		switch *mode {
		case "raw":
			done <- echo(conn, pattern(*size, 1))
		case "yamux":
			sess, err := pollmux.ClientSession(conn)
			if err != nil {
				done <- err
				return
			}
			defer sess.Close()
			var wg sync.WaitGroup
			errs := make(chan error, 3)
			for i := 0; i < 3; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					st, err := sess.OpenStream()
					if err != nil {
						errs <- err
						return
					}
					defer st.Close()
					errs <- echo(st, pattern(*size/3+i, i))
				}(i)
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				if err != nil {
					done <- err
					return
				}
			}
			done <- nil
		default:
			done <- fmt.Errorf("unknown -mode %q", *mode)
		}
	}()
	select {
	case err = <-done:
	case <-ctx.Done():
		err = errors.New("timed out")
	}
	conn.Close()
	if err != nil {
		return err
	}
	fmt.Println("PASS", conn.SessionID())
	return nil
}
