package qstash

import (
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestEventsMessagesRequest(t *testing.T) {
	t.Setenv(urlEnvProperty, "")

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/v2/logs/messages", r.URL.Path)
		assert.Equal(t, "Bearer test-token", r.Header.Get("Authorization"))

		q := r.URL.Query()
		assert.Equal(t, "prev-cursor", q.Get("cursor"))
		assert.Equal(t, "10", q.Get("count"))
		assert.Equal(t, "earliestFirst", q.Get("order"))
		assert.Equal(t, "msg_1", q.Get("messageId"))
		assert.Equal(t, "DELIVERED", q.Get("state"))
		assert.Equal(t, "https://example.com", q.Get("url"))
		assert.Equal(t, "my-group", q.Get("topicName"))
		assert.Equal(t, "my-queue", q.Get("queueName"))
		assert.Equal(t, "scd_1", q.Get("scheduleId"))
		assert.Equal(t, "1700000000000", q.Get("fromDate"))
		assert.Equal(t, "1700000060000", q.Get("toDate"))
		assert.False(t, q.Has("groupBy"))
		assert.False(t, q.Has("api"))

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"cursor": "next-cursor",
			"messages": [{
				"messageId": "msg_1",
				"url": "https://example.com",
				"topicName": "my-group",
				"header": {"Content-Type": ["application/json"]},
				"body": "eyJoZWxsbyI6IndvcmxkIn0=",
				"method": "POST",
				"maxRetries": 3,
				"labels": ["a", "b"],
				"state": "DELIVERED",
				"logs": [
					{"time": 1700000000000, "state": "CREATED"},
					{
						"time": 1700000001000,
						"state": "DELIVERED",
						"responseStatus": 200,
						"responseBody": "b2s=",
						"responseHeaders": {"X-Test": ["1", "2"]},
						"duration": 42
					}
				]
			}]
		}`))
	}))
	defer server.Close()

	client := NewClientWith(Options{Url: server.URL, Token: "test-token"})

	messages, cursor, err := client.Events().Messages(ListMessageLogsOptions{
		Cursor: "prev-cursor",
		Count:  10,
		Order:  EarliestFirst,
		Filter: EventFilter{
			MessageId:  "msg_1",
			State:      Delivered,
			Url:        "https://example.com",
			UrlGroup:   "my-group",
			Queue:      "my-queue",
			ScheduleId: "scd_1",
			Api:        "ignored",
			FromDate:   time.UnixMilli(1700000000000),
			ToDate:     time.UnixMilli(1700000060000),
		},
	})
	assert.NoError(t, err)
	assert.Equal(t, "next-cursor", cursor)
	assert.Len(t, messages, 1)

	m := messages[0]
	assert.Equal(t, "msg_1", m.MessageId)
	assert.Equal(t, "my-group", m.UrlGroup)
	assert.Equal(t, []string{"application/json"}, m.Header["Content-Type"])
	assert.Equal(t, "eyJoZWxsbyI6IndvcmxkIn0=", m.Body)
	assert.Equal(t, "POST", m.Method)
	assert.Equal(t, 3, m.MaxRetries)
	assert.Equal(t, []string{"a", "b"}, m.Labels)
	assert.Equal(t, Delivered, m.State)
	assert.Len(t, m.Logs, 2)
	assert.Equal(t, Created, m.Logs[0].State)

	entry := m.Logs[1]
	assert.Equal(t, int64(1700000001000), entry.Time)
	assert.Equal(t, Delivered, entry.State)
	assert.Equal(t, 200, entry.ResponseStatus)
	assert.Equal(t, "b2s=", entry.ResponseBody)
	assert.Equal(t, []string{"1", "2"}, entry.ResponseHeaders["X-Test"])
	assert.Equal(t, int64(42), entry.Duration)
}

func TestEventsMessagesEmptyParams(t *testing.T) {
	options := ListMessageLogsOptions{}
	assert.Empty(t, options.Params())
}

func TestEventsMessages(t *testing.T) {
	if os.Getenv(tokenEnvProperty) == "" {
		t.Skip("QSTASH_TOKEN is not set")
	}
	client := NewClientWithEnv()

	now := time.Now()
	res, err := client.PublishJSON(PublishJSONOptions{
		Url:     "http://httpstat.us/404",
		Retries: RetryCount(0),
	})
	assert.NoError(t, err)
	assert.NotEmpty(t, res.MessageId)

	assert.Eventually(t, func() bool {
		subT := &testing.T{}

		messages, _, err := client.Events().Messages(ListMessageLogsOptions{
			Filter: EventFilter{
				MessageId: res.MessageId,
				FromDate:  now,
			},
		})

		assert.NoError(subT, err)
		assert.Len(subT, messages, 1)
		if len(messages) == 1 {
			assert.Equal(subT, res.MessageId, messages[0].MessageId)
			assert.NotEmpty(subT, messages[0].Logs)
		}
		return !subT.Failed()
	}, time.Second*10, time.Millisecond*100)
}

func TestEventsMessagesRedactedBody(t *testing.T) {
	t.Setenv(urlEnvProperty, "")

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"messages": [{
			"messageId": "msg_1",
			"url": "https://example.com",
			"body": "[REDACTED, len=17, size=17 B]",
			"redactFields": ["body"],
			"state": "DELIVERED",
			"logs": [{"time": 1, "state": "DELIVERED", "responseBody": "[REDACTED, len=2, size=2 B]"}]
		}]}`))
	}))
	defer server.Close()

	client := NewClientWith(Options{Url: server.URL, Token: "test-token"})
	messages, _, err := client.Events().Messages(ListMessageLogsOptions{})
	assert.NoError(t, err)
	assert.Len(t, messages, 1)
	assert.Equal(t, "[REDACTED, len=17, size=17 B]", messages[0].Body)
	assert.Equal(t, "[REDACTED, len=2, size=2 B]", messages[0].Logs[0].ResponseBody)
}
