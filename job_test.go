package plainsqs

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"
	"go.laravel.com/queue"
)

func reserve(t *testing.T, driver *Driver, queues ...string) queue.Reserved {
	t.Helper()
	job, err := driver.Reserve(t.Context(), queues)
	if err != nil {
		t.Fatal(err)
	}
	if job == nil {
		t.Fatalf("the queues %q are empty", queues)
	}
	return job
}

func TestReserve(t *testing.T) {
	const updateJob = `{"version":1,"id":"id-1","job":"App\\Jobs\\HandlerJob","data":{"a":1},"dispatched_at":946684860}`
	tests := []struct{ name, queue, group, body, payload string }{
		{"plain message", "updates", "", `{"a":1}`, updateJob},
		{"message with data", "updates", "", `{"event":"e","data":{"a":1}}`, updateJob},
		{"queue with its own handler", "music", "", `{"a":1}`,
			`{"version":1,"id":"id-1","job":"MusicJob","data":{"a":1},"dispatched_at":946684860}`},
		{"message group", "music", "artist-7", `{"a":1}`,
			`{"version":1,"id":"id-1","job":"MusicJob","data":{"a":1},"dispatched_at":946684860,"group":"artist-7"}`},
		// Laravel Go cannot read these payloads. It fails the job and keeps the payload.
		{"null", "updates", "", "null", "null"},
		{"not JSON", "updates", "", "<xml/>", "<xml/>"},
		// Laravel Go reads the ID of a broken object, and replaces the failed job that
		// has this ID. In a JSON string, it finds no ID.
		{"broken object", "updates", "", ` {"id":"1","a":`, `" {\"id\":\"1\",\"a\":"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { // the clock starts at 946684800
				client := &fakeSQS{}
				client.send(t, test.queue, test.body)
				client.messages[0].group = test.group
				driver := newTestDriver(t, client)
				time.Sleep(time.Minute) // the message waits for its first delivery

				job := reserve(t, driver, test.queue)
				if got := string(job.Payload()); got != test.payload {
					t.Errorf("got the payload %s, want %s", got, test.payload)
				}
				if job.Queue() != test.queue || job.Attempts() != 1 {
					t.Errorf("got the queue %s and %d attempts, want %s and 1", job.Queue(), job.Attempts(), test.queue)
				}
				if got := time.Until(client.messages[0].visibleAt); got != queue.Lease {
					t.Errorf("got a reservation of %s, want %s", got, queue.Lease)
				}
			})
		})
	}
}

func TestReserveOrder(t *testing.T) {
	client := &fakeSQS{}
	client.send(t, "updates", `{}`)
	client.send(t, "music", `{}`)
	driver := newTestDriver(t, client)

	for _, want := range []string{"music", "updates"} {
		if got := reserve(t, driver, "music", "updates").Queue(); got != want {
			t.Errorf("got a job from %s, want %s", got, want)
		}
	}
	if job, err := driver.Reserve(t.Context(), []string{"music", "updates"}); job != nil || err != nil {
		t.Errorf("got %v and %v from empty queues, want nil and nil", job, err)
	}
}

// stoppedSQS gets the stop signal after it counted the delivery. As the real
// client does, it then returns no message if the context of the request ended.
type stoppedSQS struct {
	*fakeSQS
	stop context.CancelFunc
}

func (s stoppedSQS) ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, _ ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	out, err := s.fakeSQS.ReceiveMessage(ctx, in)
	s.stop()
	return out, cmp.Or(err, ctx.Err())
}

// The default is one try. If the stop used this try, the job would never run.
func TestReserveAtStop(t *testing.T) {
	client := &fakeSQS{}
	client.send(t, "music", `{}`)
	client.send(t, "music", `{}`)
	ctx, stop := context.WithCancel(t.Context())
	driver := newTestDriver(t, stoppedSQS{client, stop})

	if job, err := driver.Reserve(ctx, []string{"music"}); job == nil || err != nil {
		t.Errorf("got %v and %v during the stop, want a job", job, err)
	}
	if job, err := driver.Reserve(ctx, []string{"music"}); job != nil || !errors.Is(err, context.Canceled) {
		t.Errorf("got %v and %v after the stop, want %v", job, err, context.Canceled)
	}
	if got := len(client.received); got != 1 {
		t.Errorf("got %d requests, want 1", got)
	}
}

// brokenQueue is an SQS in which the queue "music" does not work.
type brokenQueue struct{ *fakeSQS }

func (b brokenQueue) ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, _ ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	if strings.HasSuffix(*in.QueueUrl, "/music") {
		return nil, errors.New("broken")
	}
	return b.fakeSQS.ReceiveMessage(ctx, in)
}

func TestReserveAfterBrokenQueue(t *testing.T) {
	var log strings.Builder
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))

	client := &fakeSQS{}
	client.send(t, "updates", `{}`)
	driver := newTestDriver(t, brokenQueue{client})

	if got := reserve(t, driver, "music", "updates").Queue(); got != "updates" {
		t.Errorf("got a job from %s, want updates", got)
	}
	if !strings.Contains(log.String(), "broken") {
		t.Errorf("got the log %q, want the error of the queue music", log.String())
	}
	if job, err := driver.Reserve(t.Context(), []string{"music", "updates"}); job != nil || err == nil {
		t.Errorf("got %v and %v without a job, want the error of the queue music", job, err)
	}
}

// noAttribute is an SQS that does not return one of the attributes.
type noAttribute struct {
	*fakeSQS
	name types.MessageSystemAttributeName
}

func (n noAttribute) ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, _ ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	out, err := n.fakeSQS.ReceiveMessage(ctx, in)
	delete(out.Messages[0].Attributes, string(n.name))
	return out, err
}

func TestReserveErrors(t *testing.T) {
	broken := errors.New("broken")
	client := &fakeSQS{errs: map[string]error{"ReceiveMessage": broken}}
	if job, err := newTestDriver(t, client).Reserve(t.Context(), []string{"music"}); job != nil || !errors.Is(err, broken) {
		t.Errorf("got %v and %v, want the SQS error", job, err)
	}

	// Without these attributes, Tries and RetryFor of a job have no effect.
	for _, name := range []types.MessageSystemAttributeName{"ApproximateReceiveCount", "ApproximateFirstReceiveTimestamp"} {
		client := &fakeSQS{}
		client.send(t, "music", `{}`)
		if job, err := newTestDriver(t, noAttribute{client, name}).Reserve(t.Context(), []string{"music"}); job != nil || err == nil {
			t.Errorf("no %s: got %v and %v, want an error", name, job, err)
		}
	}
}

func TestDelete(t *testing.T) {
	client := &fakeSQS{}
	client.send(t, "updates", `{}`)

	held, err := reserve(t, newTestDriver(t, client), "updates").Delete(t.Context())
	if !held || err != nil {
		t.Errorf("got %t and %v, want true", held, err)
	}
	if len(client.messages) != 0 {
		t.Error("the message is still in the queue")
	}
}

func TestRenew(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &fakeSQS{}
		client.send(t, "updates", `{}`)
		job := reserve(t, newTestDriver(t, client), "updates")

		time.Sleep(queue.Heartbeat)
		if held, err := job.Renew(t.Context()); !held || err != nil {
			t.Errorf("got %t and %v, want true", held, err)
		}
		if got := time.Until(client.messages[0].visibleAt); got != queue.Lease {
			t.Errorf("got a reservation of %s, want %s", got, queue.Lease)
		}
	})
}

func TestRelease(t *testing.T) {
	for delay, want := range map[time.Duration]time.Duration{
		0:                       0,
		10 * time.Second:        10 * time.Second,
		1500 * time.Millisecond: 2 * time.Second,
		// SQS refuses a delay that ends more than 12 hours after the delivery.
		24 * time.Hour: 12*time.Hour - 30*time.Second - 2*time.Second,
	} {
		t.Run(delay.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := &fakeSQS{}
				client.send(t, "updates", `{}`)
				driver := newTestDriver(t, client)
				job := reserve(t, driver, "updates")
				time.Sleep(30 * time.Second)

				if held, err := job.Release(t.Context(), delay); !held || err != nil {
					t.Fatalf("got %t and %v, want true", held, err)
				}
				if got := time.Until(client.messages[0].visibleAt); got != want {
					t.Errorf("the message is visible after %s, want %s", got, want)
				}
				time.Sleep(want)
				if got := reserve(t, driver, "updates").Attempts(); got != 2 {
					t.Errorf("got %d attempts, want 2", got)
				}
			})
		})
	}
}

// The worker must not see an error if SQS gave the message to a different worker.
func TestLostReservation(t *testing.T) {
	broken := errors.New("broken")
	wrongTimeout := invalidParameter("Value 43201 for parameter VisibilityTimeout is invalid.")
	tests := []struct {
		name      string
		err, want error
	}{
		{"old receipt", &types.ReceiptHandleIsInvalid{}, nil},
		{"message that is visible again", &types.MessageNotInflight{}, nil},
		{"message that is visible again, old error code", &smithy.GenericAPIError{Code: "AWS.SimpleQueueService.MessageNotInflight"}, nil},
		{"receipt that ended in a FIFO queue", invalidParameter("Value x for parameter ReceiptHandle is invalid. Reason: The receipt handle has expired."), nil},
		{"other parameter", wrongTimeout, wrongTimeout},
		{"no answer", broken, broken},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client := &fakeSQS{errs: map[string]error{"DeleteMessage": test.err, "ChangeMessageVisibility": test.err}}
			client.send(t, "updates", `{}`)
			job := reserve(t, newTestDriver(t, client), "updates")

			for method, call := range map[string]func() (bool, error){
				"Renew":   func() (bool, error) { return job.Renew(t.Context()) },
				"Delete":  func() (bool, error) { return job.Delete(t.Context()) },
				"Release": func() (bool, error) { return job.Release(t.Context(), 0) },
			} {
				if held, err := call(); held || !errors.Is(err, test.want) {
					t.Errorf("%s: got %t and %v, want false and %v", method, held, err, test.want)
				}
			}
		})
	}
}
