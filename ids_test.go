package qstash

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
)

func newRecordingClient(t *testing.T) (*Client, *[]string) {
	requests := []string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.Method+" "+r.RequestURI)
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(server.Close)
	client := NewClient("token")
	client.url = server.URL
	return client, &requests
}

func TestInvalidIdsAreNotSent(t *testing.T) {
	client, requests := newRecordingClient(t)
	endpoints := []Endpoint{{Url: "https://example.com"}}

	calls := map[string]func(id string) error{
		"Messages.Get":        func(id string) error { _, err := client.Messages().Get(id); return err },
		"Messages.Cancel":     func(id string) error { return client.Messages().Cancel(id) },
		"Messages.CancelMany": func(id string) error { _, err := client.Messages().CancelMany([]string{"msg_1", id}); return err },
		"Dlq.Get":             func(id string) error { _, err := client.Dlq().Get(id); return err },
		"Dlq.Delete":          func(id string) error { return client.Dlq().Delete(id) },
		"Dlq.DeleteMany":      func(id string) error { _, err := client.Dlq().DeleteMany([]string{"1-0", id}); return err },
		"Queues.Get":          func(id string) error { _, err := client.Queues().Get(id); return err },
		"Queues.Delete":       func(id string) error { return client.Queues().Delete(id) },
		"Queues.Pause":        func(id string) error { return client.Queues().Pause(id) },
		"Queues.Resume":       func(id string) error { return client.Queues().Resume(id) },
		"Schedules.Get":       func(id string) error { _, err := client.Schedules().Get(id); return err },
		"Schedules.Pause":     func(id string) error { return client.Schedules().Pause(id) },
		"Schedules.Resume":    func(id string) error { return client.Schedules().Resume(id) },
		"Schedules.Delete":    func(id string) error { return client.Schedules().Delete(id) },
		"UrlGroups.Get":       func(id string) error { _, err := client.UrlGroups().Get(id); return err },
		"UrlGroups.Delete":    func(id string) error { return client.UrlGroups().Delete(id) },
		"UrlGroups.Upsert":    func(id string) error { return client.UrlGroups().UpsertEndpoints(id, endpoints) },
		"UrlGroups.Remove":    func(id string) error { return client.UrlGroups().RemoveEndpoints(id, endpoints) },
		"UrlGroups.Publish": func(id string) error {
			_, err := client.UrlGroups().Publish(PublishUrlGroupOptions{UrlGroup: id})
			return err
		},
		"UrlGroups.PublishJSON": func(id string) error {
			_, err := client.UrlGroups().PublishJSON(PublishUrlGroupJSONOptions{UrlGroup: id})
			return err
		},
		"UrlGroups.Enqueue": func(id string) error {
			_, err := client.UrlGroups().Enqueue(EnqueueUrlGroupOptions{Queue: id, UrlGroup: "group"})
			return err
		},
		"UrlGroups.EnqueueJSON": func(id string) error {
			_, err := client.UrlGroups().EnqueueJSON(EnqueueUrlGroupJSONOptions{Queue: "queue", UrlGroup: id})
			return err
		},
		"Enqueue": func(id string) error {
			_, err := client.Enqueue(EnqueueOptions{Queue: id, Url: "https://example.com"})
			return err
		},
		"EnqueueJSON": func(id string) error {
			_, err := client.EnqueueJSON(EnqueueJSONOptions{Queue: id, Url: "https://example.com"})
			return err
		},
	}
	for name, call := range calls {
		for _, id := range []string{"", " ", ".", "..", "%2e%2E", "a/b", `a\b`, "a?b", "a#b", "a\nb"} {
			assert.Error(t, call(id), "%s(%q)", name, id)
		}
	}
	assert.Empty(t, *requests)
}

func TestEmptyListsAreNotSent(t *testing.T) {
	client, requests := newRecordingClient(t)

	cancelled, err := client.Messages().CancelMany(nil)
	assert.NoError(t, err)
	assert.Zero(t, cancelled)

	deleted, err := client.Dlq().DeleteMany([]string{})
	assert.NoError(t, err)
	assert.Zero(t, deleted)

	assert.Empty(t, *requests)
}

func TestValidIdsAreSent(t *testing.T) {
	client, requests := newRecordingClient(t)

	assert.NoError(t, client.Messages().Cancel("msg_26hZCxZCuWyyTWPmSVBrNB882AAAAAA"))
	assert.NoError(t, client.Dlq().Delete("1725323658779-0"))
	assert.NoError(t, client.Queues().Pause("my.queue_1-a"))
	_, err := client.Enqueue(EnqueueOptions{Queue: "queue", Url: "https://example.com/a?b=c"})
	assert.NoError(t, err)

	assert.Equal(t, []string{
		"DELETE /v2/messages/msg_26hZCxZCuWyyTWPmSVBrNB882AAAAAA",
		"DELETE /v2/dlq/1725323658779-0",
		"POST /v2/queues/my.queue_1-a/pause",
		"POST /v2/enqueue/queue/https://example.com/a?b=c",
	}, *requests)
}
