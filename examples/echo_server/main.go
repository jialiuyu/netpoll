package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/cloudwego/netpoll"
)

func main() {
	addr := flag.String("addr", ":18080", "listen address")
	readTimeout := flag.Duration("read-timeout", 30*time.Second, "connection read timeout")
	writeTimeout := flag.Duration("write-timeout", 30*time.Second, "connection write timeout")
	flag.Parse()

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		panic(fmt.Errorf("listen %s failed: %w", *addr, err))
	}
	defer ln.Close()

	loop, err := netpoll.NewEventLoop(
		onRequest,
		netpoll.WithReadTimeout(*readTimeout),
		netpoll.WithWriteTimeout(*writeTimeout),
	)
	if err != nil {
		panic(fmt.Errorf("create event loop failed: %w", err))
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- loop.Serve(ln)
	}()

	fmt.Printf("echo server listening on %s\n", *addr)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		fmt.Printf("received signal %s, shutting down...\n", sig)
	case err := <-errCh:
		if err != nil && !errors.Is(err, net.ErrClosed) {
			fmt.Printf("server stopped with error: %v\n", err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := loop.Shutdown(ctx); err != nil {
		fmt.Printf("graceful shutdown failed: %v\n", err)
	}
}

func onRequest(_ context.Context, conn netpoll.Connection) error {
	reader := conn.Reader()
	writer := conn.Writer()

	n := reader.Len()
	if n == 0 {
		return nil
	}

	payload, err := reader.Next(n)
	if err != nil {
		return err
	}
	defer reader.Release()

	if _, err = writer.WriteBinary(payload); err != nil {
		return err
	}
	return writer.Flush()
}
