package plainsqs

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

func pop(t *testing.T, queue *Queue, name string) *Job {
	t.Helper()
	job, err := queue.Pop(t.Context(), name)
	if err != nil {
		t.Fatal(err)
	}
	if job == nil {
		t.Fatalf("queue %q is empty", name)
	}
	return job
}

func TestPopEmptyQueue(t *testing.T) {
	job, err := newTestQueue(t, &fakeSQS{}).Pop(t.Context(), "")
	if job != nil || err != nil {
		t.Errorf("got %v and %v, want nil and nil", job, err)
	}
}

// The queue attributes control the wait time and the visibility timeout, so the
// request must not set them.
func TestPopRequest(t *testing.T) {
	client := &fakeSQS{}
	if _, err := newTestQueue(t, client).Pop(t.Context(), "music"); err != nil {
		t.Fatal(err)
	}
	want := &sqs.ReceiveMessageInput{
		QueueUrl:                    aws.String(testPrefix + "/music"),
		MessageSystemAttributeNames: []types.MessageSystemAttributeName{"ApproximateReceiveCount"},
	}
	if got := client.received[0]; !reflect.DeepEqual(got, want) {
		t.Errorf("got %s, want %s", toJSON(got), toJSON(want))
	}
}

func TestPop(t *testing.T) {
	tests := []struct{ name, queue, body, data, rawBody string }{
		{"plain message", "updates", `{"a":1}`,
			`{"a":1}`, `{"job":"App\\Jobs\\HandlerJob@handle","data":{"a":1},"uuid":"id-1"}`},
		{"message with data", "updates", `{"event":"e","data":{"a":1}}`,
			`{"a":1}`, `{"job":"App\\Jobs\\HandlerJob@handle","data":{"a":1},"uuid":"id-1"}`},
		{"queue with its own handler", "music", `{"a":1}`,
			`{"a":1}`, `{"job":"MusicJob@handle","data":{"a":1},"uuid":"id-1"}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client := &fakeSQS{}
			client.send(t, test.queue, test.body)

			job := pop(t, newTestQueue(t, client), test.queue)
			data, err := job.Data()
			if err != nil {
				t.Fatal(err)
			}
			for _, field := range []struct{ name, got, want string }{
				{"Data", string(data), test.data},
				{"RawBody", string(job.RawBody()), test.rawBody},
				{"OriginalBody", job.OriginalBody(), test.body},
				{"ID", job.ID(), "id-1"},
				{"QueueURL", job.QueueURL(), testPrefix + "/" + test.queue},
			} {
				if field.got != field.want {
					t.Errorf("%s: got %s, want %s", field.name, field.got, field.want)
				}
			}
			if job.Attempts() != 1 {
				t.Errorf("got %d attempts, want 1", job.Attempts())
			}
		})
	}
}

func TestPopInvalidBody(t *testing.T) {
	client := &fakeSQS{}
	client.send(t, "updates", "<xml/>")

	job := pop(t, newTestQueue(t, client), "")
	if _, err := job.Data(); !errors.Is(err, ErrInvalidBody) {
		t.Errorf("got error %v, want ErrInvalidBody", err)
	}
	if got, want := string(job.RawBody()), `{"job":"App\\Jobs\\HandlerJob@handle","data":null,"uuid":"id-1"}`; got != want {
		t.Errorf("got raw body %s, want %s", got, want)
	}
	if got := job.OriginalBody(); got != "<xml/>" {
		t.Errorf("got original body %s", got)
	}
}

type noReceiveCount struct{ *fakeSQS }

func (n noReceiveCount) ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, _ ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	in.MessageSystemAttributeNames = nil
	return n.fakeSQS.ReceiveMessage(ctx, in)
}

func TestPopErrors(t *testing.T) {
	broken := errors.New("broken")
	client := &fakeSQS{errs: map[string]error{"ReceiveMessage": broken}}
	if _, err := newTestQueue(t, client).Pop(t.Context(), ""); !errors.Is(err, broken) {
		t.Errorf("got %v, want the SQS error", err)
	}

	// Without the receive count, the worker cannot apply the number of tries.
	client = &fakeSQS{}
	client.send(t, "updates", `{}`)
	if job, err := newTestQueue(t, noReceiveCount{client}).Pop(t.Context(), ""); err == nil {
		t.Errorf("got job %v, want an error", job)
	}
}

func TestDelete(t *testing.T) {
	client := &fakeSQS{}
	client.send(t, "updates", `{}`)

	job := pop(t, newTestQueue(t, client), "")
	if err := job.Delete(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(client.messages) != 0 {
		t.Error("the message is still in the queue")
	}
	if err := job.Delete(t.Context()); err != nil {
		t.Errorf("second call: got %v, want nil", err)
	}
}

func TestRelease(t *testing.T) {
	for delay, want := range map[time.Duration]time.Duration{
		0:                       0,
		10 * time.Second:        10 * time.Second,
		1500 * time.Millisecond: 2 * time.Second,
	} {
		t.Run(delay.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := &fakeSQS{}
				client.send(t, "updates", `{}`)
				queue := newTestQueue(t, client)

				if err := pop(t, queue, "").Release(t.Context(), delay); err != nil {
					t.Fatal(err)
				}
				if got := time.Until(client.messages[0].visibleAt); got != want {
					t.Errorf("the message is visible after %s, want %s", got, want)
				}
				time.Sleep(want)
				if got := pop(t, queue, "").Attempts(); got != 2 {
					t.Errorf("got %d attempts, want 2", got)
				}
			})
		})
	}
}

func TestDeleteAndReleaseErrors(t *testing.T) {
	broken := errors.New("broken")
	client := &fakeSQS{errs: map[string]error{"DeleteMessage": broken, "ChangeMessageVisibility": broken}}
	client.send(t, "updates", `{}`)
	job := pop(t, newTestQueue(t, client), "")

	if err := job.Delete(t.Context()); !errors.Is(err, broken) {
		t.Errorf("Delete: got %v, want the SQS error", err)
	}
	if err := job.Release(t.Context(), 0); !errors.Is(err, broken) {
		t.Errorf("Release: got %v, want the SQS error", err)
	}
}

// A failed message that is sent again must give the handler the same data.
func TestPushRawOfRawBody(t *testing.T) {
	tests := []struct{ name, body, want string }{
		{"plain message", `{"a":1}`, `{"a":1}`},
		{"message from Dispatch", `{"job":"H","data":{"a":1}}`, `{"a":1}`},
		{"other keys next to data", `{"event":"e","data":{"a":1}}`, `{"a":1}`},
		// As in PHP, data that has its own data key loses one more layer.
		{"data in data", `{"data":{"data":{"a":1}}}`, `{"a":1}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client := &fakeSQS{}
			client.send(t, "updates", test.body)
			queue := newTestQueue(t, client)

			if _, err := queue.PushRaw(t.Context(), pop(t, queue, "").RawBody(), ""); err != nil {
				t.Fatal(err)
			}
			got, err := pop(t, queue, "").Data()
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != test.want {
				t.Errorf("got %s, want %s", got, test.want)
			}
		})
	}
}
