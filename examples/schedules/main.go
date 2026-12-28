// Command schedules creates a schedule that sends a message to DESTINATION_URL,
// then reads, pauses, resumes and deletes it.
//
//	go run ./examples/schedules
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

func run() (err error) {
	token, destination := os.Getenv("QSTASH_TOKEN"), os.Getenv("DESTINATION_URL")
	if token == "" || destination == "" {
		return errors.New("set QSTASH_TOKEN and DESTINATION_URL, see examples/.env.example")
	}

	// The client also reads QSTASH_URL from the environment, if it is set.
	client := qstash.NewClientWith(qstash.Options{
		Token:  token,
		Client: &http.Client{Timeout: 10 * time.Second},
	})
	schedules := client.Schedules()

	scheduleId, err := schedules.CreateJSON(qstash.ScheduleJSONOptions{
		Destination: destination,
		Cron:        "0 9 * * 1-5", // 09:00 UTC on weekdays
		Body:        map[string]any{"report": "daily"},
	})
	if err != nil {
		return fmt.Errorf("failed to create schedule: %w", err)
	}
	fmt.Println("created schedule", scheduleId)

	// Remove this to keep the schedule.
	defer func() {
		if deleteErr := schedules.Delete(scheduleId); deleteErr != nil {
			err = errors.Join(err, fmt.Errorf("failed to delete schedule %s: %w", scheduleId, deleteErr))
			return
		}
		fmt.Println("deleted the schedule")
	}()

	schedule, err := schedules.Get(scheduleId)
	if err != nil {
		return fmt.Errorf("failed to get schedule: %w", err)
	}
	fmt.Printf("cron: %s, destination: %s\n", schedule.Cron, schedule.Destination)

	// A paused schedule does not send messages until it is resumed.
	if err := schedules.Pause(scheduleId); err != nil {
		return fmt.Errorf("failed to pause schedule: %w", err)
	}
	if err := schedules.Resume(scheduleId); err != nil {
		return fmt.Errorf("failed to resume schedule: %w", err)
	}
	fmt.Println("paused and resumed the schedule")

	all, err := schedules.List()
	if err != nil {
		return fmt.Errorf("failed to list schedules: %w", err)
	}
	fmt.Printf("there are %d schedules in total\n", len(all))
	return nil
}
