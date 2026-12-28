package plainsqs

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"go.laravel.com/queue"
)

// envelope is the default message format of the PHP package.
type envelope struct {
	Job  string          `json:"job"`
	Data json.RawMessage `json:"data"`
}

// payloadVersion is the version of the format of queuedJob.
const payloadVersion = 1

// queuedJob is a job as Laravel Go keeps it in a queue.
type queuedJob struct {
	Version      int             `json:"version"`
	ID           string          `json:"id"`
	Job          string          `json:"job"`
	Data         json.RawMessage `json:"data"`
	DispatchedAt int64           `json:"dispatched_at"` // Unix time in seconds
	Group        string          `json:"group,omitempty"`
}

// checkFormat returns an error if this version of Laravel Go cannot read a
// queuedJob. The format is internal to Laravel Go, and its worker deletes each
// message that it cannot read.
func checkFormat(version int) error {
	payload, err := encode(queuedJob{Version: version, Data: json.RawMessage("{}")})
	if err != nil {
		return err
	}
	q, err := queue.New(queue.Config{
		Default:     "discard",
		Connections: map[string]queue.Connection{"discard": {Driver: queue.DiscardDriver}},
	})
	if err != nil {
		return err
	}
	// Retry reads the payload as the worker does. Then the driver discards the job.
	if err := q.Retry(context.Background(), queue.FailedJob{Connection: "discard", Payload: payload}); err != nil {
		return fmt.Errorf("plainsqs: this version of Laravel Go has a different job format: %w", err)
	}
	return nil
}

// encode is json.Marshal without HTML escapes. PHP does not escape <, > and &.
// Each escape adds 5 bytes, and SQS limits the size of a message.
func encode(value any) (json.RawMessage, error) {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimSpace(buffer.Bytes()), nil
}

// fields returns the top-level keys of a JSON object, or nil for other JSON.
// A map keeps the letter case of the keys, as PHP does. A struct does not.
func fields(body []byte) map[string]json.RawMessage {
	var object map[string]json.RawMessage
	if err := json.Unmarshal(body, &object); err != nil {
		return nil
	}
	return object
}

// isset is isset() in PHP: it is false for a missing key and for null.
func isset(value json.RawMessage) bool {
	return len(value) > 0 && string(value) != "null"
}

// text returns a JSON string as Go text, or "" for other JSON.
func text(value json.RawMessage) string {
	var s string
	_ = json.Unmarshal(value, &s)
	return s
}

// isJob reports whether a JSON object is a job of Laravel or of Laravel Go.
func isJob(object map[string]json.RawMessage) bool {
	return isset(object["job"]) && isset(object["data"])
}

// unwrap returns the data of a job. Other JSON stays the same.
func unwrap(payload json.RawMessage) json.RawMessage {
	if object := fields(payload); isJob(object) {
		return object["data"]
	}
	return payload
}

// unreadable returns a payload that Laravel Go cannot read, so the job fails and
// failed_jobs keeps the text. Laravel Go reads the ID of a broken object, and
// replaces the failed job that has this ID. In a JSON string, it finds no ID.
func unreadable(body string) []byte {
	if strings.HasPrefix(strings.TrimSpace(body), "{") {
		text, _ := encode(body) // a string has no JSON error
		return text
	}
	return []byte(body)
}

// handlerData returns the part of a message body that the job gets: the value of
// "data" if it is set, or the full body. It returns nil if the body is null or is
// not valid JSON.
func handlerData(body string) json.RawMessage {
	var full json.RawMessage
	if err := json.Unmarshal([]byte(body), &full); err != nil || !isset(full) {
		return nil
	}
	if data := fields(full)["data"]; isset(data) {
		return data
	}
	return full
}
