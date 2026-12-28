package plainsqs

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"go.laravel.com/queue"
)

// Without these errors, a queue would run the wrong job or no job.
func TestNewErrors(t *testing.T) {
	for name, cfg := range map[string]Config{
		"no default handler": {},
		"queue URL":          {DefaultHandler: "HandlerJob", Handlers: map[string]string{testPrefix + "/music": "MusicJob"}},
		"queue ARN":          {DefaultHandler: "HandlerJob", Handlers: map[string]string{"arn:aws:sqs:eu-west-1:123456789012:music": "MusicJob"}},
		"account and queue":  {DefaultHandler: "HandlerJob", Handlers: map[string]string{"123456789012/music": "MusicJob"}},
		"no job name":        {DefaultHandler: "HandlerJob", Handlers: map[string]string{"music": ""}},
	} {
		if _, err := New(&fakeSQS{}, cfg); err == nil {
			t.Errorf("%s: got no error", name)
		}
	}
}

// A Driver is safe for concurrent use, so it must not share the map.
func TestNewCopiesHandlers(t *testing.T) {
	handlers := map[string]string{"music": "MusicJob"}
	driver, err := New(&fakeSQS{}, Config{Handlers: handlers, DefaultHandler: "HandlerJob"})
	if err != nil {
		t.Fatal(err)
	}
	handlers["music"] = "OtherJob"
	if got := driver.cfg.handlerName(testPrefix + "/music"); got != "MusicJob" {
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
			if _, err := newTestDriver(t, client).Dispatch(t.Context(), test.job); err != nil {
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

			id, err := newTestDriver(t, client).Dispatch(t.Context(), test.job)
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
	driver := newTestDriver(t, client)
	for range 2 {
		if _, err := driver.Dispatch(t.Context(), DispatcherJob{Queue: "orders.fifo", MessageGroupID: "g"}); err != nil {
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
	driver := newTestDriver(t, client)

	if _, err := driver.Dispatch(t.Context(), DispatcherJob{}); !errors.Is(err, broken) {
		t.Errorf("got %v, want the SQS error", err)
	}
	if _, err := driver.Dispatch(t.Context(), DispatcherJob{Data: make(chan int)}); err == nil || errors.Is(err, broken) {
		t.Errorf("got %v, want a JSON error", err)
	}
}

func TestPush(t *testing.T) {
	tests := []struct{ name, payload, want string }{
		{"failed job of PHP", `{"job":"H@handle","data":{"a":1},"uuid":"id-1"}`, `{"a":1}`},
		{"failed job of PHP without data", `{"job":"H@handle","data":null,"uuid":"id-1"}`, `{"job":"H@handle","data":null,"uuid":"id-1"}`},
		{"other JSON", `{"a":1,"group":"g","batch":2}`, `{"a":1,"group":"g","batch":2}`},
		{"event of AWS", `{"version":"0","id":"1","data":{"a":1}}`, `{"version":"0","id":"1","data":{"a":1}}`},
		{"text", `<xml/>`, `<xml/>`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client := &fakeSQS{}
			if err := newTestDriver(t, client).Push(t.Context(), "music", []byte(test.payload), 0); err != nil {
				t.Fatal(err)
			}
			want := &sqs.SendMessageInput{QueueUrl: aws.String(testPrefix + "/music"), MessageBody: &test.want}
			if got := client.sent[0]; !reflect.DeepEqual(got, want) {
				t.Errorf("got %s, want %s", toJSON(got), toJSON(want))
			}
		})
	}
}

// newFilledDriver fills the queue "updates" with one message that is ready, one
// that has a delay, and one that a worker has now. The queue "music" has one.
func newFilledDriver(t *testing.T, client *fakeSQS) *Driver {
	t.Helper()
	driver := newTestDriver(t, client)
	client.send(t, "updates", `{}`)
	reserve(t, driver, "updates")
	client.send(t, "updates", `{}`)
	if _, err := driver.Dispatch(t.Context(), DispatcherJob{Delay: time.Minute}); err != nil {
		t.Fatal(err)
	}
	client.send(t, "music", `{}`)
	return driver
}

func TestSizes(t *testing.T) {
	driver := newFilledDriver(t, &fakeSQS{})
	for name, want := range map[string]queue.Sizes{
		"":      {Pending: 1, Delayed: 1, Reserved: 1},
		"music": {Pending: 1},
		"empty": {},
	} {
		if got, err := driver.Sizes(t.Context(), name); err != nil || got != want {
			t.Errorf("queue %q: got %+v and error %v, want %+v", name, got, err, want)
		}
	}
}

func TestClear(t *testing.T) {
	client := &fakeSQS{}
	driver := newFilledDriver(t, client)

	if got, err := driver.Clear(t.Context(), ""); err != nil || got != 3 {
		t.Errorf("got %d and error %v, want 3", got, err)
	}
	if len(client.messages) != 1 || client.messages[0].url != testPrefix+"/music" {
		t.Errorf("got %d messages, want only the message in music", len(client.messages))
	}
}

func TestSizesAndClearErrors(t *testing.T) {
	broken := errors.New("broken")
	for _, operation := range []string{"GetQueueAttributes", "PurgeQueue"} {
		client := &fakeSQS{errs: map[string]error{operation: broken}}
		if _, err := newFilledDriver(t, client).Clear(t.Context(), ""); !errors.Is(err, broken) {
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
