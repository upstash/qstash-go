package qstash

import (
	"net/http"
	"time"
)

type Events struct {
	client *Client
}

type EventState string

var (
	Created         EventState = "CREATED"
	Active          EventState = "ACTIVE"
	Retry           EventState = "RETRY"
	Error           EventState = "ERROR"
	InProgress      EventState = "IN_PROGRESS"
	Delivered       EventState = "DELIVERED"
	Failed          EventState = "FAILED"
	CancelRequested EventState = "CANCEL_REQUESTED"
	Canceled        EventState = "CANCELED"
)

type Event struct {
	// Time is the timestamp of this event in Unix time (milliseconds).
	Time int64 `json:"time"`
	// MessageId is the ID of associated message.
	MessageId string `json:"messageId"`
	// State is the current state of the message.
	State EventState `json:"state"`
	// Error is set only if the status of the message is an error.
	Error string `json:"error,omitempty"`
	// NextDeliveryTime is the next scheduled time of the message in milliseconds
	NextDeliveryTime int64 `json:"nextDeliveryTime,omitempty"`
	// Url is the destination url
	Url string `json:"url"`
	// UrlGroup is the name of the url group if this message was sent through an url group, empty otherwise.
	UrlGroup string `json:"topicName,omitempty"`
	// Endpoint is the name of the endpoint if this message was sent through an url group, empty otherwise.
	EndpointName string `json:"endpointName,omitempty"`
	// Api is the name of the api if this message was sent to an api.
	Api string `json:"api,omitempty"`
	// QueueName is the name of the queue if this message is enqueued on a queue, empty otherwise.
	QueueName string `json:"queueName,omitempty"`
	// ScheduleId is the ID of responsible schedule if the message is triggered by a schedule.
	ScheduleId string `json:"scheduleId,omitempty"`
}

type EventFilter struct {
	// MessageId filters events by the ID of the message.
	MessageId string
	// State filters events by the state of the message.
	State EventState
	// Url filters events by the URL of the message.
	Url string
	// UrlGroup filters events by URL group of the message.
	UrlGroup string
	// Api filters events by the API name of the message.
	Api string
	// Queue filters events by queue name.
	Queue string
	// ScheduleId filters events by schedule ID.
	ScheduleId string
	// FromDate filters events by starting time in milliseconds.
	FromDate time.Time
	// ToDate filters events by ending time in milliseconds.
	ToDate time.Time
}

type listEventsResponse struct {
	Cursor string  `json:"cursor,omitempty"`
	Events []Event `json:"events"`
}

// List retrieves all events that occurred, such as message creation or delivery.
func (e *Events) List(options ListEventsOptions) ([]Event, string, error) {
	opts := requestOptions{
		method: http.MethodGet,
		path:   "/v2/events",
		params: options.Params(),
	}
	response, _, err := e.client.fetchWith(opts)
	if err != nil {
		return nil, "", err
	}
	events, err := parse[listEventsResponse](response)
	if err != nil {
		return nil, "", err
	}
	return events.Events, events.Cursor, nil
}

// MessageLog is a message together with all of its log entries.
type MessageLog struct {
	// MessageId is the ID of the message.
	MessageId string `json:"messageId"`
	// DlqId is the ID of the message in the DLQ, if it is there.
	DlqId string `json:"dlqId,omitempty"`
	// Url is the destination url.
	Url string `json:"url"`
	// UrlGroup is the name of the url group if this message was sent through an url group, empty otherwise.
	UrlGroup string `json:"topicName,omitempty"`
	// EndpointName is the name of the endpoint if this message was sent through an url group, empty otherwise.
	EndpointName string `json:"endpointName,omitempty"`
	// ScheduleId is the ID of responsible schedule if the message is triggered by a schedule.
	ScheduleId string `json:"scheduleId,omitempty"`
	// QueueName is the name of the queue if this message is enqueued on a queue, empty otherwise.
	QueueName string `json:"queueName,omitempty"`
	// Header is the HTTP headers sent to the destination.
	Header map[string][]string `json:"header,omitempty"`
	// Body is the base64 encoded body of the message.
	// It is a placeholder string instead when the body is redacted (see RedactFields).
	Body string `json:"body,omitempty"`
	// Timeout is the HTTP timeout of the message in seconds.
	Timeout int64 `json:"timeout,omitempty"`
	// Method is the HTTP method used to deliver the message.
	Method string `json:"method,omitempty"`
	// Callback is the url called after each delivery attempt.
	Callback string `json:"callback,omitempty"`
	// CallbackHeaders is the HTTP headers sent to the callback url.
	CallbackHeaders map[string][]string `json:"callbackHeaders,omitempty"`
	// FailureCallback is the url called when the delivery fails.
	FailureCallback string `json:"failureCallback,omitempty"`
	// FailureCallbackHeaders is the HTTP headers sent to the failure callback url.
	FailureCallbackHeaders map[string][]string `json:"failureCallbackHeaders,omitempty"`
	// MaxRetries is the number of retries for the message.
	MaxRetries int `json:"maxRetries,omitempty"`
	// FlowControlKey is the flow control key of the message.
	FlowControlKey string `json:"flowControlKey,omitempty"`
	// Rate is the flow control rate of the message.
	Rate int `json:"rate,omitempty"`
	// Period is the flow control period of the message in seconds.
	Period int `json:"period,omitempty"`
	// Parallelism is the flow control parallelism of the message.
	Parallelism int `json:"parallelism,omitempty"`
	// RetryDelayExpr is the expression used to compute the delay between retries.
	RetryDelayExpr string `json:"retryDelayExpr,omitempty"`
	// Label is the label of the message.
	//
	// Deprecated: use Labels instead.
	Label string `json:"label,omitempty"`
	// Labels are the labels of the message.
	Labels []string `json:"labels,omitempty"`
	// CallerIp is the IP address of the publisher of the message.
	CallerIp string `json:"callerIp,omitempty"`
	// RedactFields are the fields of the message that are redacted.
	RedactFields []string `json:"redactFields,omitempty"`
	// Host is the host of the destination url.
	Host string `json:"host,omitempty"`
	// Path is the path of the destination url.
	Path string `json:"path,omitempty"`
	// State is the resolved state of the message.
	// It is Delivered if any log entry is Delivered, otherwise the last Failed, Canceled or CancelRequested state,
	// otherwise the last state other than Created.
	State EventState `json:"state"`
	// Logs are the log entries of the message.
	Logs []MessageLogEntry `json:"logs"`
}

// MessageLogEntry is a single log entry of a message.
type MessageLogEntry struct {
	// Time is the timestamp of this entry in Unix time (milliseconds).
	Time int64 `json:"time"`
	// State is the state of the message at this entry.
	State EventState `json:"state"`
	// Error is set only if the status of the message is an error.
	Error string `json:"error,omitempty"`
	// NextDeliveryTime is the next scheduled time of the message in milliseconds.
	NextDeliveryTime int64 `json:"nextDeliveryTime,omitempty"`
	// ResponseStatus is the HTTP status code returned by the destination.
	ResponseStatus int `json:"responseStatus,omitempty"`
	// ResponseBody is the base64 encoded body returned by the destination.
	// It is a placeholder string instead when the response body is redacted.
	ResponseBody string `json:"responseBody,omitempty"`
	// ResponseHeaders is the HTTP headers returned by the destination.
	ResponseHeaders map[string][]string `json:"responseHeaders,omitempty"`
	// Duration is the duration of the delivery attempt in milliseconds.
	Duration int64 `json:"duration,omitempty"`
	// CallerIp is set only if it differs from the caller IP of the message, such as the IP that canceled it.
	CallerIp string `json:"callerIp,omitempty"`
}

type listMessageLogsResponse struct {
	Cursor   string       `json:"cursor,omitempty"`
	Messages []MessageLog `json:"messages"`
}

// Messages retrieves message logs grouped by message, with each message's metadata
// returned once alongside its log entries.
// It returns the messages and a cursor to fetch the next page, which is empty when there are no more messages.
func (e *Events) Messages(options ListMessageLogsOptions) ([]MessageLog, string, error) {
	opts := requestOptions{
		method: http.MethodGet,
		path:   "/v2/logs/messages",
		params: options.Params(),
	}
	response, _, err := e.client.fetchWith(opts)
	if err != nil {
		return nil, "", err
	}
	messages, err := parse[listMessageLogsResponse](response)
	if err != nil {
		return nil, "", err
	}
	return messages.Messages, messages.Cursor, nil
}
