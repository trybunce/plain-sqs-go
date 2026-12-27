package plainsqs

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

func TestNewQueueNeedsDefaultHandler(t *testing.T) {
	if _, err := NewQueue(&fakeSQS{}, Config{}); err == nil {
		t.Error("got no error")
	}
}

func TestNewQueueConnection(t *testing.T) {
	for connection, want := range map[string]string{"": "sqs-plain", "sqs-other": "sqs-other"} {
		queue, err := NewQueue(&fakeSQS{}, Config{Connection: connection, DefaultHandler: "HandlerJob"})
		if err != nil {
			t.Fatal(err)
		}
		if got := queue.cfg.Connection; got != want {
			t.Errorf("connection %q: got %q, want %q", connection, got, want)
		}
	}
}

// A Queue is safe for concurrent use, so it must not share the map.
func TestNewQueueCopiesHandlers(t *testing.T) {
	handlers := map[string]string{"music": "MusicJob"}
	queue, err := NewQueue(&fakeSQS{}, Config{Handlers: handlers, DefaultHandler: "HandlerJob"})
	if err != nil {
		t.Fatal(err)
	}
	handlers["music"] = "OtherJob"
	if got := queue.cfg.handlerName(testPrefix + "/music"); got != "MusicJob" {
		t.Errorf("got the handler %s, want MusicJob", got)
	}
}

func TestDispatchBody(t *testing.T) {
	song := map[string]any{"music": "M.I.A. - Bad girls", "time": 1462511642}
	jobAndData := map[string]any{"job": "x", "data": 5}

	tests := []struct {
		name string
		job  DispatcherJob
		want string
	}{
		{"default", DispatcherJob{Data: song},
			`{"job":"App\\Jobs\\HandlerJob","data":{"music":"M.I.A. - Bad girls","time":1462511642}}`},
		{"queue with its own handler", DispatcherJob{Data: song, Queue: "music"},
			`{"job":"App\\Jobs\\HandlerJob","data":{"music":"M.I.A. - Bad girls","time":1462511642}}`},
		{"no data", DispatcherJob{}, `{"job":"App\\Jobs\\HandlerJob","data":null}`},
		{"data has the keys job and data", DispatcherJob{Data: jobAndData},
			`{"job":"App\\Jobs\\HandlerJob","data":{"data":5,"job":"x"}}`},
		{"plain", DispatcherJob{Data: song, Plain: true}, `{"music":"M.I.A. - Bad girls","time":1462511642}`},
		{"plain raw JSON", DispatcherJob{Data: json.RawMessage(`{"id":9007199254740993}`), Plain: true},
			`{"id":9007199254740993}`},
		{"plain data has the keys job and data", DispatcherJob{Data: jobAndData, Plain: true}, `5`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client := &fakeSQS{}
			if _, err := newTestQueue(t, client).Dispatch(t.Context(), test.job); err != nil {
				t.Fatal(err)
			}
			if got := *client.sent[0].MessageBody; got != test.want {
				t.Errorf("got %s, want %s", got, test.want)
			}
		})
	}
}

func TestDispatchRequest(t *testing.T) {
	tests := []struct {
		name string
		job  DispatcherJob
		want sqs.SendMessageInput
	}{
		{"default queue", DispatcherJob{},
			sqs.SendMessageInput{QueueUrl: aws.String(testPrefix + "/updates")}},
		{"other queue", DispatcherJob{Queue: "music"},
			sqs.SendMessageInput{QueueUrl: aws.String(testPrefix + "/music")}},
		{"delay", DispatcherJob{Delay: 90 * time.Second},
			sqs.SendMessageInput{QueueUrl: aws.String(testPrefix + "/updates"), DelaySeconds: 90}},
		{"delay with a part of a second", DispatcherJob{Delay: 1500 * time.Millisecond},
			sqs.SendMessageInput{QueueUrl: aws.String(testPrefix + "/updates"), DelaySeconds: 2}},
		{"delay in the past", DispatcherJob{Delay: -time.Minute},
			sqs.SendMessageInput{QueueUrl: aws.String(testPrefix + "/updates")}},
		{"standard queue has no deduplication", DispatcherJob{MessageGroupID: "tenant-1", DeduplicationID: "d"},
			sqs.SendMessageInput{QueueUrl: aws.String(testPrefix + "/updates"), MessageGroupId: aws.String("tenant-1")}},
		{"FIFO queue has no delay", DispatcherJob{Queue: "orders.fifo", Delay: time.Minute, MessageGroupID: "g", DeduplicationID: "d"},
			sqs.SendMessageInput{
				QueueUrl:               aws.String(testPrefix + "/orders.fifo"),
				MessageGroupId:         aws.String("g"),
				MessageDeduplicationId: aws.String("d"),
			}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client := &fakeSQS{}
			test.job.Data = "x"
			test.job.Plain = true
			test.want.MessageBody = aws.String(`"x"`)

			id, err := newTestQueue(t, client).Dispatch(t.Context(), test.job)
			if err != nil {
				t.Fatal(err)
			}
			if id != "id-1" {
				t.Errorf("got message ID %q, want id-1", id)
			}
			if got := client.sent[0]; !reflect.DeepEqual(got, &test.want) {
				t.Errorf("got %s, want %s", toJSON(got), toJSON(test.want))
			}
		})
	}
}

func TestDispatchFIFODeduplicationIsUnique(t *testing.T) {
	client := &fakeSQS{}
	queue := newTestQueue(t, client)
	for range 2 {
		if _, err := queue.Dispatch(t.Context(), DispatcherJob{Queue: "orders.fifo", MessageGroupID: "g"}); err != nil {
			t.Fatal(err)
		}
	}
	first, second := aws.ToString(client.sent[0].MessageDeduplicationId), aws.ToString(client.sent[1].MessageDeduplicationId)
	if first == "" || first == second {
		t.Errorf("got the IDs %q and %q, want two different IDs", first, second)
	}
}

func TestDispatchErrors(t *testing.T) {
	broken := errors.New("broken")
	client := &fakeSQS{errs: map[string]error{"SendMessage": broken}}
	queue := newTestQueue(t, client)

	if _, err := queue.Dispatch(t.Context(), DispatcherJob{}); !errors.Is(err, broken) {
		t.Errorf("got %v, want the SQS error", err)
	}
	if _, err := queue.Dispatch(t.Context(), DispatcherJob{Data: make(chan int)}); err == nil || errors.Is(err, broken) {
		t.Errorf("got %v, want a JSON error", err)
	}
}

func TestPushRaw(t *testing.T) {
	tests := []struct{ name, payload, want string }{
		{"raw body of a failed job", `{"job":"H@handle","data":{"a":1},"uuid":"id-1"}`, `{"a":1}`},
		{"plain JSON", `{"a":1}`, `{"a":1}`},
		{"failed job without data", `{"job":"H@handle","data":null,"uuid":"id-1"}`, `{"job":"H@handle","data":null,"uuid":"id-1"}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client := &fakeSQS{}
			if _, err := newTestQueue(t, client).PushRaw(t.Context(), []byte(test.payload), "music"); err != nil {
				t.Fatal(err)
			}
			if got := *client.sent[0].MessageBody; got != test.want {
				t.Errorf("got %s, want %s", got, test.want)
			}
			if got := *client.sent[0].QueueUrl; got != testPrefix+"/music" {
				t.Errorf("got queue %s", got)
			}
		})
	}
}

// PHP sends null for invalid JSON, and then the message is lost.
func TestPushRawInvalidJSON(t *testing.T) {
	for _, payload := range [][]byte{nil, {}, []byte("{bad")} {
		client := &fakeSQS{}
		if _, err := newTestQueue(t, client).PushRaw(t.Context(), payload, ""); err == nil {
			t.Errorf("payload %q: got no error", payload)
		}
		if len(client.sent) != 0 {
			t.Errorf("payload %q: sent %s", payload, *client.sent[0].MessageBody)
		}
	}
}

// newFilledQueue returns the queue "updates" with one message that is ready, one
// that has a delay, and one that a worker has now. The queue "music" has one.
func newFilledQueue(t *testing.T, client *fakeSQS) *Queue {
	t.Helper()
	queue := newTestQueue(t, client)
	client.send(t, "updates", `{}`)
	pop(t, queue, "updates")
	client.send(t, "updates", `{}`)
	if _, err := queue.Dispatch(t.Context(), DispatcherJob{Delay: time.Minute}); err != nil {
		t.Fatal(err)
	}
	client.send(t, "music", `{}`)
	return queue
}

func TestSize(t *testing.T) {
	queue := newFilledQueue(t, &fakeSQS{})
	for name, want := range map[string]int{"": 3, "music": 1, "empty": 0} {
		if got, err := queue.Size(t.Context(), name); err != nil || got != want {
			t.Errorf("queue %q: got %d and error %v, want %d", name, got, err, want)
		}
	}
}

func TestClear(t *testing.T) {
	client := &fakeSQS{}
	queue := newFilledQueue(t, client)

	if got, err := queue.Clear(t.Context(), ""); err != nil || got != 3 {
		t.Errorf("got %d and error %v, want 3", got, err)
	}
	if len(client.messages) != 1 || client.messages[0].url != testPrefix+"/music" {
		t.Errorf("got %d messages, want only the message in music", len(client.messages))
	}
}

func TestSizeAndClearErrors(t *testing.T) {
	broken := errors.New("broken")
	for _, operation := range []string{"GetQueueAttributes", "PurgeQueue"} {
		client := &fakeSQS{errs: map[string]error{operation: broken}}
		if _, err := newFilledQueue(t, client).Clear(t.Context(), ""); !errors.Is(err, broken) {
			t.Errorf("%s: got %v, want the SQS error", operation, err)
		}
		if len(client.messages) != 4 {
			t.Errorf("%s: got %d messages, want 4", operation, len(client.messages))
		}
	}
}

func toJSON(value any) string {
	text, _ := json.Marshal(value)
	return string(text)
}
