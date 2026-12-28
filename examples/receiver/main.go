// Command receiver is an HTTP server that accepts messages from QStash only.
//
//	go run ./examples/receiver
package main

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/upstash/qstash-go"
)

// Raise this if you publish larger messages.
const maxBodyBytes = 1 << 20

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	if os.Getenv("QSTASH_CURRENT_SIGNING_KEY") == "" || os.Getenv("QSTASH_NEXT_SIGNING_KEY") == "" {
		return errors.New("set QSTASH_CURRENT_SIGNING_KEY and QSTASH_NEXT_SIGNING_KEY, see examples/.env.example")
	}
	port := os.Getenv("PORT")
	if port == "" {
		port = "3000"
	}

	mux := http.NewServeMux()
	mux.Handle("POST /webhook", webhook(qstash.NewReceiverWithEnv(), os.Getenv("DESTINATION_URL")))
	server := &http.Server{
		Addr:         ":" + port,
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 30 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	serveErr := make(chan error, 1)
	go func() { serveErr <- server.ListenAndServe() }()
	log.Printf("listening on http://localhost:%s/webhook", port)

	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
	}

	// Let the messages in progress finish.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return server.Shutdown(shutdownCtx)
}

// webhook verifies that a request comes from QStash before processing it.
// If url is not empty, the message must also have been published to that URL.
func webhook(receiver *qstash.Receiver, url string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// The signature covers the raw body, so read it before parsing.
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
		if err != nil {
			http.Error(w, "failed to read body", http.StatusBadRequest)
			return
		}

		err = receiver.Verify(qstash.VerifyOptions{
			Signature: r.Header.Get("Upstash-Signature"),
			Url:       url,
			Body:      string(body),
		})
		if err != nil {
			log.Print("rejected a request with an invalid signature")
			http.Error(w, "invalid signature", http.StatusUnauthorized)
			return
		}

		// QStash delivers at least once: use the message ID to skip duplicates
		// if processing a message twice is a problem.
		log.Printf("message %s, retried %s times: %s",
			r.Header.Get("Upstash-Message-Id"), r.Header.Get("Upstash-Retried"), body)

		// Any status other than 2xx makes QStash retry the message.
		w.WriteHeader(http.StatusOK)
	}
}
