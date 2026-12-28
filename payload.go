package plainsqs

import (
	"bytes"
	"encoding/json"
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
