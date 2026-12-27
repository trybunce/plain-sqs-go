package plainsqs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// newTestWorker returns a worker for the queue "updates". The slice gets the
// jobs that go to OnFailed.
func newTestWorker(t *testing.T, client SQSAPI, handler Handler) (*Worker, *[]FailedJob) {
	t.Helper()
	failed := &[]FailedJob{}
	worker := NewWorker(newTestQueue(t, client))
	worker.Register(`App\Jobs\HandlerJob`, handler)
	worker.Logger = slog.New(slog.DiscardHandler)
	worker.OnFailed = func(ctx context.Context, job FailedJob) error {
		if err := ctx.Err(); err != nil {
			return err // a database refuses a context that ended
		}
		*failed = append(*failed, job)
		return nil
	}
	return worker, failed
}

func processNext(t *testing.T, worker *Worker) {
	t.Helper()
	found, err := worker.ProcessNext(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("found no message")
	}
}

func TestProcessNextResult(t *testing.T) {
	const deleted = -1 // the message is not in the queue
	const backoff, release, timeout = 7 * time.Second, 5 * time.Second, 20 * time.Second
	boom := errors.New("boom")

	returnNil := func(context.Context, *Job, json.RawMessage) error { return nil }
	returnError := func(context.Context, *Job, json.RawMessage) error { return boom }
	releaseAndReturn := func(err error) HandlerFunc {
		return func(ctx context.Context, job *Job, _ json.RawMessage) error {
			if err := job.Release(ctx, release); err != nil {
				t.Error(err)
			}
			return err
		}
	}
	failWith := func(err error) HandlerFunc {
		return func(_ context.Context, job *Job, _ json.RawMessage) error {
			job.Fail(err)
			return nil
		}
	}
	panics := func(context.Context, *Job, json.RawMessage) error { panic("boom") }
	waitAndReturn := func(err error) HandlerFunc {
		return func(ctx context.Context, _ *Job, _ json.RawMessage) error {
			<-ctx.Done()
			return err
		}
	}

	tests := []struct {
		name    string
		tries   int
		handler HandlerFunc
		visible time.Duration // the time until SQS delivers the message again
		failure string        // the error that OnFailed gets
	}{
		{"success", 1, returnNil, deleted, ""},
		{"success with no limit of tries", 0, returnNil, deleted, ""},

		{"error", 3, returnError, backoff, ""},
		{"error with no limit of tries", 0, returnError, backoff, ""},
		{"error at the last try", 1, returnError, deleted, "boom"},

		{"panic", 3, panics, backoff, ""},
		{"panic at the last try", 1, panics, deleted, "panic: boom\ngoroutine "}, // with the stack

		{"release", 3, releaseAndReturn(nil), release, ""},
		{"release at the last try", 1, releaseAndReturn(nil), release, ""},
		{"release and error", 3, releaseAndReturn(boom), release, ""},
		{"release and error at the last try", 1, releaseAndReturn(boom), deleted, "boom"},

		{"fail", 3, failWith(boom), deleted, "boom"},
		{"fail without an error", 3, failWith(nil), deleted, ErrManuallyFailed.Error()},
		{"release and fail", 3, func(ctx context.Context, job *Job, _ json.RawMessage) error {
			job.Fail(boom)
			return job.Release(ctx, release)
		}, deleted, "boom"},
		{"fail two times", 3, func(_ context.Context, job *Job, _ json.RawMessage) error {
			job.Fail(boom)
			job.Fail(errors.New("second error"))
			return nil
		}, deleted, "boom"},
		{"fail and delete", 3, func(ctx context.Context, job *Job, _ json.RawMessage) error {
			job.Fail(boom)
			return job.Delete(ctx)
		}, deleted, "boom"},
		{"delete and fail", 3, func(ctx context.Context, job *Job, _ json.RawMessage) error {
			defer job.Fail(boom)
			return job.Delete(ctx)
		}, deleted, ""},
		{"delete and error", 1, func(ctx context.Context, job *Job, _ json.RawMessage) error {
			return errors.Join(job.Delete(ctx), boom)
		}, deleted, ""},

		{"timeout", 3, waitAndReturn(boom), fakeVisibility - timeout, ""},
		{"timeout at the last try", 1, waitAndReturn(boom), deleted, ErrTimeout.Error()},
		{"success after the timeout", 1, waitAndReturn(nil), deleted, ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := &fakeSQS{}
				client.send(t, "updates", `{}`)
				worker, failed := newTestWorker(t, client, test.handler)
				worker.Tries = test.tries
				worker.Backoff = []time.Duration{backoff}
				worker.Timeout = timeout

				processNext(t, worker)

				visible := time.Duration(deleted)
				if len(client.messages) > 0 {
					visible = time.Until(client.messages[0].visibleAt)
				}
				if visible != test.visible {
					t.Errorf("the message is visible after %v, want %v (%v is deleted)", visible, test.visible, time.Duration(deleted))
				}
				failure := ""
				if len(*failed) > 0 {
					failure = (*failed)[0].Exception.Error()
				}
				if (failure == "") != (test.failure == "") || !strings.Contains(failure, test.failure) {
					t.Errorf("OnFailed got %q, want %q", failure, test.failure)
				}
			})
		})
	}
}

func TestProcessNextDefaultTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &fakeSQS{}
		client.send(t, "updates", `{}`)
		start := time.Now()
		worker, failed := newTestWorker(t, client, HandlerFunc(func(ctx context.Context, _ *Job, _ json.RawMessage) error {
			<-ctx.Done()
			return ctx.Err()
		}))
		processNext(t, worker)

		if got := time.Since(start); got != time.Minute {
			t.Errorf("the timeout is %v, want 1m", got)
		}
		if len(*failed) != 1 || !errors.Is((*failed)[0].Exception, ErrTimeout) || !errors.Is((*failed)[0].Exception, context.DeadlineExceeded) {
			t.Errorf("got %v, want ErrTimeout and the error of the handler", *failed)
		}
	})
}

func TestProcessNextNoTimeout(t *testing.T) {
	client := &fakeSQS{}
	client.send(t, "updates", `{}`)
	worker, _ := newTestWorker(t, client, HandlerFunc(func(ctx context.Context, _ *Job, _ json.RawMessage) error {
		if deadline, ok := ctx.Deadline(); ok {
			t.Errorf("the handler has the deadline %v", deadline)
		}
		return nil
	}))
	worker.Timeout = 0
	processNext(t, worker)
}

func TestProcessNextTooManyAttempts(t *testing.T) {
	client := &fakeSQS{}
	client.send(t, "updates", `{}`)
	client.messages[0].receives = 1 // a worker had the message before and stopped
	worker, failed := newTestWorker(t, client, HandlerFunc(func(context.Context, *Job, json.RawMessage) error {
		t.Error("the handler must not run")
		return nil
	}))
	processNext(t, worker)

	if len(client.messages) != 0 {
		t.Error("the message is still in the queue")
	}
	if len(*failed) != 1 || !errors.Is((*failed)[0].Exception, ErrMaxAttempts) {
		t.Errorf("got %v, want ErrMaxAttempts", *failed)
	}
}

func TestProcessNextInvalidBody(t *testing.T) {
	client := &fakeSQS{}
	client.send(t, "updates", "<xml/>")
	worker, failed := newTestWorker(t, client, HandlerFunc(func(context.Context, *Job, json.RawMessage) error {
		t.Error("the handler must not run")
		return nil
	}))
	processNext(t, worker)

	if len(*failed) != 1 {
		t.Fatalf("got %d failed jobs, want 1", len(*failed))
	}
	job := (*failed)[0]
	if !errors.Is(job.Exception, ErrInvalidBody) {
		t.Errorf("got %v, want ErrInvalidBody", job.Exception)
	}
	if job.OriginalBody != "<xml/>" {
		t.Errorf("got the original body %q", job.OriginalBody)
	}
}

func TestProcessNextFailedJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &fakeSQS{}
		client.send(t, "updates", `{"event":"e","data":{"a":1}}`)
		worker, failed := newTestWorker(t, client, HandlerFunc(func(context.Context, *Job, json.RawMessage) error {
			return errors.New("boom")
		}))
		processNext(t, worker)

		if len(*failed) != 1 {
			t.Fatalf("got %d failed jobs, want 1", len(*failed))
		}
		job := (*failed)[0]
		for _, field := range []struct{ name, got, want string }{
			{"UUID", job.UUID, "id-1"},
			{"Connection", job.Connection, "sqs-plain"},
			{"Queue", job.Queue, testPrefix + "/updates"},
			{"Payload", string(job.Payload), `{"job":"App\\Jobs\\HandlerJob@handle","data":{"a":1},"uuid":"id-1"}`},
			{"OriginalBody", job.OriginalBody, `{"event":"e","data":{"a":1}}`},
			{"Exception", job.Exception.Error(), "boom"},
			{"FailedAt", job.FailedAt.String(), time.Now().String()},
		} {
			if field.got != field.want {
				t.Errorf("%s: got %s, want %s", field.name, field.got, field.want)
			}
		}
	})
}

// failingHandler has the optional method Failed.
type failingHandler struct {
	failed func(ctx context.Context, data json.RawMessage, err error)
}

func (h failingHandler) Handle(context.Context, *Job, json.RawMessage) error {
	return errors.New("boom")
}

func (h failingHandler) Failed(ctx context.Context, _ *Job, data json.RawMessage, err error) {
	if h.failed != nil {
		h.failed(ctx, data, err)
	}
}

func TestFailedHandler(t *testing.T) {
	client := &fakeSQS{}
	client.send(t, "updates", `{"a":1}`)
	calls := 0
	worker, failed := newTestWorker(t, client, failingHandler{func(_ context.Context, data json.RawMessage, err error) {
		calls++
		if string(data) != `{"a":1}` || err.Error() != "boom" {
			t.Errorf("Failed got the data %s and the error %v", data, err)
		}
	}})
	processNext(t, worker)

	if calls != 1 || len(*failed) != 1 {
		t.Errorf("got %d calls of Failed and %d of OnFailed, want 1 and 1", calls, len(*failed))
	}
}

func TestFailedHandlerPanic(t *testing.T) {
	client := &fakeSQS{}
	client.send(t, "updates", `{}`)
	worker, failed := newTestWorker(t, client, failingHandler{func(context.Context, json.RawMessage, error) { panic("oops") }})
	var log bytes.Buffer
	worker.Logger = slog.New(slog.NewTextHandler(&log, nil))
	processNext(t, worker)

	if len(*failed) != 1 || len(client.messages) != 0 {
		t.Errorf("got %d failed jobs and %d messages, want 1 and 0", len(*failed), len(client.messages))
	}
	if !strings.Contains(log.String(), "oops") {
		t.Errorf("the log does not have the panic: %s", log.String())
	}
}

// If OnFailed does not keep the message, SQS has the only copy. SQS delivers it
// again until OnFailed succeeds, and Failed must not send a mail each time.
func TestOnFailedError(t *testing.T) {
	for name, onFailed := range map[string]func(context.Context, FailedJob) error{
		"error": func(context.Context, FailedJob) error { return errors.New("no database") },
		"panic": func(context.Context, FailedJob) error { panic("no database") },
	} {
		t.Run(name, func(t *testing.T) {
			client := &fakeSQS{}
			client.send(t, "updates", `{}`)
			worker, _ := newTestWorker(t, client, failingHandler{func(context.Context, json.RawMessage, error) {
				t.Error("Failed ran, but OnFailed did not keep the message")
			}})
			worker.OnFailed = onFailed
			processNext(t, worker)

			if len(client.messages) != 1 {
				t.Error("the message is lost")
			}
		})
	}
}

// A database that does not answer must not stop the worker.
func TestFailureTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &fakeSQS{}
		client.send(t, "updates", `{}`)
		worker, _ := newTestWorker(t, client, failingHandler{func(ctx context.Context, _ json.RawMessage, _ error) {
			<-ctx.Done()
		}})
		worker.OnFailed = func(ctx context.Context, _ FailedJob) error {
			<-ctx.Done()
			return nil
		}
		start := time.Now()
		processNext(t, worker)

		if got := time.Since(start); got != 2*time.Minute {
			t.Errorf("Failed and OnFailed ended after %v, want 1m for each", got)
		}
		if len(client.messages) != 0 {
			t.Error("the message is still in the queue")
		}
	})
}

func TestReleaseErrorKeepsTheMessage(t *testing.T) {
	client := &fakeSQS{errs: map[string]error{"ChangeMessageVisibility": errors.New("no network")}}
	client.send(t, "updates", `{}`)
	worker, _ := newTestWorker(t, client, HandlerFunc(func(ctx context.Context, job *Job, _ json.RawMessage) error {
		_ = job.Release(ctx, time.Minute) // the handler ignores the error
		return nil
	}))
	processNext(t, worker)

	if len(client.messages) != 1 {
		t.Error("the message is lost")
	}
}

func TestDeleteErrorDeletesAgain(t *testing.T) {
	client := &fakeSQS{errs: map[string]error{"DeleteMessage": errors.New("no network")}}
	client.send(t, "updates", `{}`)
	worker, _ := newTestWorker(t, client, HandlerFunc(func(ctx context.Context, job *Job, _ json.RawMessage) error {
		_ = job.Delete(ctx) // the handler ignores the error
		client.errs = nil   // the network is back
		return nil
	}))
	processNext(t, worker)

	if len(client.messages) != 0 {
		t.Error("SQS delivers the message again")
	}
}

// Tracing libraries keep their data in the context.
func TestHandlerGetsContextValues(t *testing.T) {
	type key struct{}
	client := &fakeSQS{}
	client.send(t, "updates", `{}`)
	worker, _ := newTestWorker(t, client, HandlerFunc(func(ctx context.Context, _ *Job, _ json.RawMessage) error {
		if got := ctx.Value(key{}); got != "trace-1" {
			t.Errorf("got the value %v, want trace-1", got)
		}
		return nil
	}))
	if _, err := worker.ProcessNext(context.WithValue(t.Context(), key{}, "trace-1")); err != nil {
		t.Fatal(err)
	}
}

func TestDefaultLogger(t *testing.T) {
	if got := NewWorker(newTestQueue(t, &fakeSQS{})).logger(); got != slog.Default() {
		t.Errorf("got the logger %v, want slog.Default()", got)
	}
}

// The log is the only place that shows these errors.
func TestLogHasEachError(t *testing.T) {
	boom := errors.New("boom")
	for _, test := range []struct {
		name    string
		handler HandlerFunc
		broken  string // the call that returns an error
		want    []string
	}{
		{"handler before the last try", func(context.Context, *Job, json.RawMessage) error { return boom },
			"", []string{"boom"}},
		{"handler and release", func(context.Context, *Job, json.RawMessage) error { return boom },
			"ChangeMessageVisibility", []string{"boom", "broken ChangeMessageVisibility"}},
		{"delete after a success", func(context.Context, *Job, json.RawMessage) error { return nil },
			"DeleteMessage", []string{"broken DeleteMessage"}},
		{"Fail and OnFailed", func(_ context.Context, job *Job, _ json.RawMessage) error { job.Fail(boom); return nil },
			"OnFailed", []string{"boom", "broken OnFailed"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			broken := map[string]error{test.broken: errors.New("broken " + test.broken)}
			client := &fakeSQS{errs: broken}
			client.send(t, "updates", `{}`)
			worker, _ := newTestWorker(t, client, test.handler)
			worker.Tries = 2
			worker.OnFailed = func(context.Context, FailedJob) error { return broken["OnFailed"] }
			var log bytes.Buffer
			worker.Logger = slog.New(slog.NewTextHandler(&log, nil))
			processNext(t, worker)

			for _, want := range test.want {
				if !strings.Contains(log.String(), want) {
					t.Errorf("the log does not have %q: %s", want, log.String())
				}
			}
		})
	}
}

func TestLogHasNoMessageBody(t *testing.T) {
	client := &fakeSQS{errs: map[string]error{"DeleteMessage": errors.New("no network")}}
	client.send(t, "updates", `{"card":"4242"}`)
	worker, _ := newTestWorker(t, client, HandlerFunc(func(context.Context, *Job, json.RawMessage) error {
		return errors.New("boom")
	}))
	var log bytes.Buffer
	worker.Logger = slog.New(slog.NewTextHandler(&log, nil))
	processNext(t, worker)

	for _, want := range []string{"message_id=id-1", "queue=" + testPrefix + "/updates", "attempt=1", "boom", "no network"} {
		if !strings.Contains(log.String(), want) {
			t.Errorf("the log does not have %q: %s", want, log.String())
		}
	}
	if strings.Contains(log.String(), "4242") {
		t.Errorf("the log has the message body: %s", log.String())
	}
}

func TestProcessNextPriority(t *testing.T) {
	client := &fakeSQS{}
	var order []string
	handler := func(name string) HandlerFunc {
		return func(_ context.Context, _ *Job, data json.RawMessage) error {
			order = append(order, name+" "+string(data))
			return nil
		}
	}
	worker, _ := newTestWorker(t, client, handler("default"))
	worker.Register("MusicJob", handler("music"))
	worker.Queues = []string{"music", "updates"}

	client.send(t, "updates", `1`)
	client.send(t, "updates", `2`)
	client.send(t, "music", `3`)
	processNext(t, worker)
	processNext(t, worker)
	client.send(t, "music", `4`)
	processNext(t, worker)
	processNext(t, worker)

	if got, want := strings.Join(order, ", "), "music 3, default 1, music 4, default 2"; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
	if found, err := worker.ProcessNext(t.Context()); found || err != nil {
		t.Errorf("empty queues: got %v and %v, want false and nil", found, err)
	}
}

func TestProcessNextCompletesTheMessage(t *testing.T) {
	client := &fakeSQS{}
	client.send(t, "updates", `{}`)
	ctx, cancel := context.WithCancel(t.Context())
	worker, failed := newTestWorker(t, client, HandlerFunc(func(ctx context.Context, _ *Job, _ json.RawMessage) error {
		cancel() // the process gets SIGTERM
		return ctx.Err()
	}))
	if found, err := worker.ProcessNext(ctx); !found || err != nil {
		t.Errorf("got %v and %v, want true and nil", found, err)
	}
	if len(client.messages) != 0 || len(*failed) != 0 {
		t.Errorf("got %d messages and %d failed jobs, want 0 and 0", len(client.messages), len(*failed))
	}

	client.send(t, "updates", `{}`)
	if found, err := worker.ProcessNext(ctx); found || err != nil {
		t.Errorf("after the end: got %v and %v, want false and nil", found, err)
	}
	if got := client.messages[0].receives; got != 0 {
		t.Errorf("after the end: the worker received a message")
	}
}

// slowSQS calls a function while a receive call is in progress.
type slowSQS struct {
	*fakeSQS
	duringReceive func()
}

func (s slowSQS) ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, _ ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	s.duringReceive()
	return s.fakeSQS.ReceiveMessage(ctx, in)
}

// If the worker stops a receive call, SQS can count an attempt that no handler
// saw.
func TestProcessNextCompletesTheReceiveCall(t *testing.T) {
	client := &fakeSQS{}
	client.send(t, "updates", `{}`)
	ctx, cancel := context.WithCancel(t.Context())
	worker, _ := newTestWorker(t, slowSQS{client, cancel}, HandlerFunc(func(context.Context, *Job, json.RawMessage) error {
		return nil
	}))
	if found, err := worker.ProcessNext(ctx); !found || err != nil {
		t.Errorf("got %v and %v, want true and nil", found, err)
	}
	if len(client.messages) != 0 {
		t.Error("the message is still in the queue")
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

func TestProcessNextBrokenQueue(t *testing.T) {
	client := &fakeSQS{}
	client.send(t, "updates", `{}`)
	handler := HandlerFunc(func(context.Context, *Job, json.RawMessage) error { return nil })
	worker, _ := newTestWorker(t, brokenQueue{client}, handler)
	worker.Register("MusicJob", handler)
	worker.Queues = []string{"music", "updates"}

	if found, err := worker.ProcessNext(t.Context()); !found || err == nil || !strings.Contains(err.Error(), "broken") {
		t.Errorf("got %v and %v, want true and the error of the queue music", found, err)
	}
	if len(client.messages) != 0 {
		t.Error("the message in the queue updates is not handled")
	}
}

func TestProcessNextReceiveError(t *testing.T) {
	broken := errors.New("broken")
	worker, _ := newTestWorker(t, &fakeSQS{errs: map[string]error{"ReceiveMessage": broken}}, failingHandler{})
	if found, err := worker.ProcessNext(t.Context()); found || !errors.Is(err, broken) {
		t.Errorf("got %v and %v, want false and the SQS error", found, err)
	}
}

// runFor runs the worker on the fake clock of synctest and then ends ctx.
func runFor(t *testing.T, worker *Worker, d time.Duration) {
	t.Helper()
	start := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), d)
	defer cancel()
	if err := worker.Run(ctx); err != nil {
		t.Errorf("got the error %v, want nil", err)
	}
	if got := time.Since(start); got != d {
		t.Errorf("Run returned after %v, want %v", got, d)
	}
}

func TestRunPollTimes(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		want string
	}{
		{"empty queue", nil, "[0s 3s 6s 9s]"},
		{"receive error", errors.New("broken"), "[0s 4s 8s]"}, // 1 s more, as in PHP
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var polls []time.Duration
				client := &fakeSQS{errs: map[string]error{"ReceiveMessage": test.err}}
				worker, _ := newTestWorker(t, slowSQS{client, func() {
					polls = append(polls, time.Since(start))
				}}, failingHandler{})
				var log bytes.Buffer
				worker.Logger = slog.New(slog.NewTextHandler(&log, nil))
				runFor(t, worker, 10*time.Second)

				if got := fmt.Sprint(polls); got != test.want {
					t.Errorf("got the polls %s, want %s", got, test.want)
				}
				if got := strings.Count(log.String(), "broken"); test.err != nil && got != len(polls) {
					t.Errorf("the log has %d errors, want %d", got, len(polls))
				}
			})
		})
	}
}

// runTimes runs a worker with one message and returns the times when the handler
// starts.
func runTimes(t *testing.T, handler HandlerFunc, change func(*Worker)) (times string, failed []FailedJob) {
	t.Helper()
	start := time.Now()
	var starts []time.Duration
	client := &fakeSQS{}
	client.send(t, "updates", `{}`)
	worker, jobs := newTestWorker(t, client, HandlerFunc(func(ctx context.Context, job *Job, data json.RawMessage) error {
		starts = append(starts, time.Since(start))
		return handler(ctx, job, data)
	}))
	worker.Sleep = time.Second
	change(worker)
	runFor(t, worker, 10*time.Minute)

	if len(client.messages) != 0 {
		t.Error("the message is still in the queue")
	}
	return fmt.Sprint(starts), *jobs
}

func TestRunBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		returnError := func(context.Context, *Job, json.RawMessage) error { return errors.New("boom") }
		times, failed := runTimes(t, returnError, func(w *Worker) {
			w.Tries = 4
			w.Backoff = []time.Duration{10 * time.Second, time.Minute}
		})
		if want := "[0s 10s 1m10s 2m10s]"; times != want {
			t.Errorf("the handler ran at %s, want %s", times, want)
		}
		if len(failed) != 1 || failed[0].Exception.Error() != "boom" {
			t.Errorf("OnFailed got %v, want boom one time", failed)
		}
	})
}

// Each delivery is an attempt, so a handler that releases needs more than 1 try.
func TestRunRelease(t *testing.T) {
	releaseOnce := func(ctx context.Context, job *Job, _ json.RawMessage) error {
		if job.Attempts() > 1 {
			return nil
		}
		return job.Release(ctx, 5*time.Second)
	}
	synctest.Test(t, func(t *testing.T) {
		times, failed := runTimes(t, releaseOnce, func(w *Worker) { w.Tries = 2 })
		if want := "[0s 5s]"; times != want || len(failed) != 0 {
			t.Errorf("2 tries: the handler ran at %s and OnFailed got %v, want %s and no job", times, failed, want)
		}

		times, failed = runTimes(t, releaseOnce, func(w *Worker) { w.Tries = 1 })
		if want := "[0s]"; times != want || len(failed) != 1 || !errors.Is(failed[0].Exception, ErrMaxAttempts) {
			t.Errorf("1 try: the handler ran at %s and OnFailed got %v, want %s and ErrMaxAttempts", times, failed, want)
		}
	})
}

func TestRunCompletesTheMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &fakeSQS{}
		client.send(t, "updates", `1`)
		client.send(t, "updates", `2`)
		ctx, cancel := context.WithCancel(t.Context())
		worker, _ := newTestWorker(t, client, HandlerFunc(func(context.Context, *Job, json.RawMessage) error {
			cancel() // the process gets SIGTERM
			time.Sleep(10 * time.Second)
			return nil
		}))
		if err := worker.Run(ctx); err != nil {
			t.Errorf("got the error %v, want nil", err)
		}
		if len(client.messages) != 1 || client.messages[0].receives != 0 {
			t.Errorf("got %d messages, want only the message that no handler saw", len(client.messages))
		}
	})
}

func TestRunConcurrent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const messages, workers = 20, 4
		client := &fakeSQS{}
		for range messages {
			client.send(t, "updates", `{}`)
		}
		var mu sync.Mutex
		handled := map[string]time.Duration{}
		start := time.Now()
		worker, _ := newTestWorker(t, client, HandlerFunc(func(_ context.Context, job *Job, _ json.RawMessage) error {
			time.Sleep(time.Second)
			mu.Lock()
			defer mu.Unlock()
			if _, ok := handled[job.ID()]; ok {
				t.Errorf("the handler got the message %s two times", job.ID())
			}
			handled[job.ID()] = time.Since(start)
			return nil
		}))
		var group sync.WaitGroup
		for range workers {
			group.Go(func() { runFor(t, worker, time.Minute) })
		}
		group.Wait()

		if len(handled) != messages {
			t.Errorf("got %d messages, want %d", len(handled), messages)
		}
		for id, end := range handled {
			if end > messages/workers*time.Second {
				t.Errorf("the message %s was complete after %v: the workers do not run at the same time", id, end)
			}
		}
	})
}

// A worker with one of these mistakes loses messages or does nothing, so it
// must not start.
func TestWorkerSetupErrors(t *testing.T) {
	for name, change := range map[string]func(*Worker){
		"no OnFailed":            func(w *Worker) { w.OnFailed = nil },
		"no queues":              func(w *Worker) { w.Queues = nil },
		"handler not registered": func(w *Worker) { w.Queues = []string{"updates", "music"} },
		"handler is nil":         func(w *Worker) { w.Register(`App\Jobs\HandlerJob`, nil) },
		"queue without a URL":    func(w *Worker) { w.queue.cfg.Prefix = "" },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := &fakeSQS{}
				client.send(t, "updates", `{}`)
				worker, _ := newTestWorker(t, client, failingHandler{})
				change(worker)
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()

				if _, err := worker.ProcessNext(ctx); err == nil {
					t.Error("ProcessNext returned no error")
				}
				if err := worker.Run(ctx); err == nil {
					t.Error("Run returned no error")
				}
				if len(client.received) != 0 {
					t.Error("the worker received a message")
				}
			})
		})
	}
}
