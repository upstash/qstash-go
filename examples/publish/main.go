// Command publish sends a JSON message to DESTINATION_URL through QStash.
//
//	go run ./examples/publish
package main

import (
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/upstash/qstash-go"
)

func main() {
	log.SetFlags(0)
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	token, destination := os.Getenv("QSTASH_TOKEN"), os.Getenv("DESTINATION_URL")
	if token == "" || destination == "" {
		return errors.New("set QSTASH_TOKEN and DESTINATION_URL, see examples/.env.example")
	}

	// The client also reads QSTASH_URL from the environment, if it is set.
	client := qstash.NewClientWith(qstash.Options{
		Token:  token,
		Client: &http.Client{Timeout: 10 * time.Second},
	})

	res, err := client.PublishJSON(qstash.PublishJSONOptions{
		Url:  destination,
		Body: map[string]any{"hello": "world"},
		// These headers are forwarded to the destination.
		Headers: map[string]string{"X-Example": "qstash-go"},
		// Deliver after 3 seconds, and retry at most twice if the destination
		// does not respond with a 2xx status.
		Delay:   "3s",
		Retries: qstash.RetryCount(2),
	})
	if err != nil {
		return fmt.Errorf("failed to publish: %w", err)
	}
	fmt.Println("published message", res.MessageId)
	return nil
}
