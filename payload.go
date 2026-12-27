package plainsqs

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

// ErrInvalidBody means that a message body is null or is not valid JSON.
var ErrInvalidBody = errors.New("plainsqs: message body is null or is not valid JSON")

// envelope is the layer that the PHP package puts around the data.
type envelope struct {
	Job  string          `json:"job"`
	Data json.RawMessage `json:"data"`
	UUID string          `json:"uuid,omitempty"`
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

// unwrap returns the data of an envelope. Other JSON stays the same.
func unwrap(payload json.RawMessage) json.RawMessage {
	object := fields(payload)
	if isset(object["job"]) && isset(object["data"]) {
		return object["data"]
	}
	return payload
}

// handlerData returns the part of a message body that the handler gets: the
// value of "data" if it is set, or the full body.
func handlerData(body string) (json.RawMessage, error) {
	var full json.RawMessage
	if err := json.Unmarshal([]byte(body), &full); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidBody, err)
	}
	if !isset(full) {
		return nil, ErrInvalidBody
	}
	if data := fields(full)["data"]; isset(data) {
		return data, nil
	}
	return full, nil
}
