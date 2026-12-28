package plainsqs

import (
	"encoding/json"
	"testing"
)

func TestHandlerData(t *testing.T) {
	tests := []struct{ name, body, want string }{
		{"no data key", `{"music":"Bad girls","time":1}`, `{"music":"Bad girls","time":1}`},
		{"data key", `{"job":"App\\Jobs\\HandlerJob","data":{"a":1}}`, `{"a":1}`},
		{"other keys next to data", `{"event":"e","data":{"a":1},"version":"2"}`, `{"a":1}`},
		{"data is null", `{"data":null,"a":1}`, `{"data":null,"a":1}`},
		{"data is false", `{"data":false}`, `false`},
		{"data is zero", `{"data":0}`, `0`},
		{"data is empty text", `{"data":""}`, `""`},
		{"data is an empty list", `{"data":[]}`, `[]`},
		{"key with a different letter case", `{"Data":{"a":1}}`, `{"Data":{"a":1}}`},
		{"two data keys", `{"data":1,"data":2}`, `2`},
		{"list", `[1,2]`, `[1,2]`},
		{"text", `"hello"`, `"hello"`},
		{"number", `5`, `5`},
		{"integer larger than a float64 can hold", `{"data":{"id":9007199254740993}}`, `{"id":9007199254740993}`},
		{"space around the body", " {\"a\":1}\n", `{"a":1}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := handlerData(test.body); string(got) != test.want {
				t.Errorf("got %s, want %s", got, test.want)
			}
		})
	}
}

func TestHandlerDataInvalidBody(t *testing.T) {
	for _, body := range []string{"null", " null ", "", "hello", `{"a":`, `{"a":1} x`} {
		if got := handlerData(body); got != nil {
			t.Errorf("body %q: got %s, want nil", body, got)
		}
	}
}

func TestUnwrap(t *testing.T) {
	tests := []struct{ name, payload, want string }{
		{"failed job of PHP", `{"job":"H@handle","data":{"a":1},"uuid":"u"}`, `{"a":1}`},
		{"only one layer", `{"job":"H","data":{"job":"x","data":5}}`, `{"job":"x","data":5}`},
		{"data is false", `{"job":"H","data":false}`, `false`},
		{"data is null", `{"job":"H","data":null}`, `{"job":"H","data":null}`},
		{"job is null", `{"job":null,"data":1}`, `{"job":null,"data":1}`},
		{"no job", `{"data":{"a":1}}`, `{"data":{"a":1}}`},
		{"keys with a different letter case", `{"Job":"H","Data":1}`, `{"Job":"H","Data":1}`},
		{"list", `["job","data"]`, `["job","data"]`},
		{"null", `null`, `null`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := unwrap(json.RawMessage(test.payload)); string(got) != test.want {
				t.Errorf("got %s, want %s", got, test.want)
			}
		})
	}
}

func TestEncode(t *testing.T) {
	tests := []struct {
		name  string
		value any
		want  string
	}{
		{"no HTML escapes", map[string]string{"html": "<b>&</b>"}, `{"html":"<b>&</b>"}`},
		{"no HTML escapes in raw JSON", json.RawMessage(`{"html":"<b>&</b>"}`), `{"html":"<b>&</b>"}`},
		{"message to send", envelope{Job: `App\Jobs\HandlerJob`, Data: json.RawMessage(`{"a":1}`)}, `{"job":"App\\Jobs\\HandlerJob","data":{"a":1}}`},
		{"message without data", envelope{Job: "H"}, `{"job":"H","data":null}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := encode(test.value)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != test.want {
				t.Errorf("got %s, want %s", got, test.want)
			}
		})
	}
}

func TestEncodeError(t *testing.T) {
	for name, value := range map[string]any{
		"value that JSON does not support": make(chan int),
		"raw JSON that is not valid":       json.RawMessage(`{"a":`),
	} {
		t.Run(name, func(t *testing.T) {
			if got, err := encode(value); err == nil {
				t.Errorf("got %s, want an error", got)
			}
		})
	}
}

func TestCheckFormat(t *testing.T) {
	if err := checkFormat(payloadVersion); err != nil {
		t.Errorf("got %v, want nil", err)
	}
	if err := checkFormat(payloadVersion + 1); err == nil {
		t.Error("got no error for a format that Laravel Go cannot read")
	}
}
