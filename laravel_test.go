package plainsqs

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"go.laravel.com/queue"
	"go.laravel.com/queuetest"
)

// The tests in this file use the real queue and the real worker of Laravel Go,
// because the format of a queued job is internal to Laravel Go.

const testConnection = "sqs-plain"

// musicJob is the job of the queue "music".
type musicJob struct {
	Music   string `json:"music"`
	options *queue.Options
}

func (musicJob) JobName() string { return "MusicJob" }

func (j musicJob) JobOptions() queue.Options {
	return *cmp.Or(j.options, &queue.Options{Tries: 2, Backoff: []time.Duration{10 * time.Second}, Timeout: time.Hour})
}

func (j musicJob) Handle(ctx context.Context) error { return handle(ctx, j.Music) }

// updateJob is the job of all other queues.
type updateJob struct {
	Music string `json:"music"`
}

func (updateJob) JobName() string { return `App\Jobs\HandlerJob` }

func (updateJob) JobOptions() queue.Options { return queue.Options{RetryFor: time.Hour} }

func (j updateJob) Handle(ctx context.Context) error { return handle(ctx, j.Music) }

type handlerKey struct{}

// handle calls the function that a test gave to work.
func handle(ctx context.Context, music string) error {
	return ctx.Value(handlerKey{}).(func(context.Context, string) error)(ctx, music)
}

// newLaravelQueue returns the queue of an application that uses the driver.
func newLaravelQueue(t *testing.T, driver *Driver) *queue.Queue {
	t.Helper()
	q, err := queue.New(queue.Config{
		Default:     testConnection,
		Connections: map[string]queue.Connection{testConnection: {Driver: driver, Queue: "updates"}},
		Jobs:        []any{musicJob{}, updateJob{}},
		Logger:      slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	return q
}

// work runs the next job of a queue. The job calls handle.
func work(t *testing.T, driver *Driver, name string, handle func(ctx context.Context, music string) error) queue.Outcome {
	t.Helper()
	worker, err := newLaravelQueue(t, driver).Worker(testConnection)
	if err != nil {
		t.Fatal(err)
	}
	processed, err := worker.Process(context.WithValue(t.Context(), handlerKey{}, handle), reserve(t, driver, name))
	if err != nil {
		t.Fatal(err)
	}
	return processed.Outcome
}

func TestWorkerRunsMessage(t *testing.T) {
	tests := []struct{ name, queue, body, job string }{
		{"plain message", "music", `{"music":"Sail"}`, "MusicJob"},
		{"other keys next to data", "music", `{"event":"play","data":{"music":"Sail"}}`, "MusicJob"},
		{"default message of PHP", "music", `{"job":"App\\Jobs\\HandlerJob","data":{"music":"Sail"}}`, "MusicJob"},
		{"queue without its own handler", "updates", `{"music":"Sail"}`, `App\Jobs\HandlerJob`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client := &fakeSQS{}
			client.send(t, test.queue, test.body)

			type run struct {
				id                           queue.JobID
				job, connection, from, music string
				number                       int
			}
			var got run
			outcome := work(t, newTestDriver(t, client), test.queue, func(ctx context.Context, music string) error {
				a := queue.AttemptOf(ctx)
				got = run{a.ID(), a.Name(), a.Connection(), a.Queue(), music, a.Number()}
				return nil
			})
			if want := (run{"id-1", test.job, testConnection, test.queue, "Sail", 1}); got != want {
				t.Errorf("got %+v, want %+v", got, want)
			}
			if outcome != queue.Succeeded || len(client.messages) != 0 {
				t.Errorf("got the outcome %q and %d messages, want succeeded and 0", outcome, len(client.messages))
			}
		})
	}
}

// The PHP package deletes a message that its handler releases. This one does not.
func TestWorkerKeepsMessage(t *testing.T) {
	tests := []struct {
		name    string
		result  error
		outcome queue.Outcome
		delay   time.Duration
	}{
		{"error", errors.New("broken"), queue.Retrying, 10 * time.Second},
		{"release", queue.Release(time.Minute), queue.Released, time.Minute},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := &fakeSQS{}
				client.send(t, "music", `{"music":"Sail"}`)
				driver := newTestDriver(t, client)

				if got := work(t, driver, "music", func(context.Context, string) error { return test.result }); got != test.outcome {
					t.Errorf("got the outcome %q, want %q", got, test.outcome)
				}
				time.Sleep(test.delay - time.Nanosecond)
				if job, err := driver.Reserve(t.Context(), []string{"music"}); job != nil || err != nil {
					t.Fatalf("got %v and %v before the end of the delay, want nil and nil", job, err)
				}
				time.Sleep(time.Nanosecond)
				work(t, driver, "music", func(ctx context.Context, music string) error {
					if number := queue.AttemptOf(ctx).Number(); number != 2 || music != "Sail" {
						t.Errorf("got attempt %d with %q, want 2 with Sail", number, music)
					}
					return nil
				})
			})
		})
	}
}

// The job runs longer than one reservation, so the worker must renew it.
func TestWorkerRenewsReservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &fakeSQS{}
		client.send(t, "music", `{}`)
		driver := newTestDriver(t, client)

		outcome := work(t, driver, "music", func(ctx context.Context, _ string) error {
			for range 10 * 60 {
				time.Sleep(time.Second)
				if job, err := driver.Reserve(ctx, []string{"music"}); job != nil || err != nil {
					t.Errorf("got %v and %v while the job runs, want nil and nil", job, err)
					break
				}
			}
			return nil
		})
		if outcome != queue.Succeeded || len(client.messages) != 0 {
			t.Errorf("got the outcome %q and %d messages, want succeeded and 0", outcome, len(client.messages))
		}
	})
}

// RetryFor counts from the first delivery, so an old message runs after a long stop
// of all workers.
func TestWorkerRetryFor(t *testing.T) {
	for age, want := range map[time.Duration]queue.Outcome{59 * time.Minute: queue.Succeeded, 61 * time.Minute: queue.Failed} {
		synctest.Test(t, func(t *testing.T) {
			client := &fakeSQS{}
			client.send(t, "updates", `{}`)
			driver := newTestDriver(t, client)
			time.Sleep(24 * time.Hour)
			reserve(t, driver, "updates") // its worker crashes
			time.Sleep(age)
			if got := work(t, driver, "updates", func(context.Context, string) error { return nil }); got != want {
				t.Errorf("%s after the first delivery: got the outcome %q, want %q", age, got, want)
			}
		})
	}
}

func TestWorkerFailsUnreadableMessage(t *testing.T) {
	for _, body := range []string{
		"null",
		"<xml/>",
		`{"music":"Sail"`,
		`{"music":"Sail","music":"Run"}`,
		strings.Repeat("[", 10_000) + strings.Repeat("]", 10_000), // the maximum depth in Go
	} {
		client := &fakeSQS{}
		client.send(t, "music", body)
		outcome := work(t, newTestDriver(t, client), "music", func(context.Context, string) error { return nil })
		if outcome != queue.Failed || len(client.messages) != 0 {
			t.Errorf("body %.40s: got the outcome %q and %d messages, want failed and 0", body, outcome, len(client.messages))
		}
	}
}

func TestLaravelDispatch(t *testing.T) {
	musicURL, fifoURL := aws.String(testPrefix+"/music"), aws.String(testPrefix+"/music.fifo")
	song := musicJob{Music: "Sail"}
	tests := []struct {
		name  string
		job   any
		route func(*queue.Queue) *queue.Queue
		want  sqs.SendMessageInput
	}{
		{"default queue of the connection", updateJob{Music: "Sail"}, func(q *queue.Queue) *queue.Queue { return q },
			sqs.SendMessageInput{QueueUrl: aws.String(testPrefix + "/updates")}},
		{"queue, delay and group", song, func(q *queue.Queue) *queue.Queue {
			return q.OnQueue("music").Delay(time.Minute).OnGroup("artist-7")
		},
			sqs.SendMessageInput{QueueUrl: musicURL, DelaySeconds: 60, MessageGroupId: aws.String("artist-7")}},
		{"FIFO queue", song, func(q *queue.Queue) *queue.Queue {
			return q.OnQueue("music.fifo").OnGroup("artist-7").DeduplicationID("play-1")
		},
			sqs.SendMessageInput{QueueUrl: fifoURL, MessageGroupId: aws.String("artist-7"), MessageDeduplicationId: aws.String("play-1")}},
		{"FIFO queue without a group", song, func(q *queue.Queue) *queue.Queue { return q.OnQueue("music.fifo").DeduplicationID("play-1") },
			sqs.SendMessageInput{QueueUrl: fifoURL, MessageGroupId: aws.String("music.fifo"), MessageDeduplicationId: aws.String("play-1")}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client := &fakeSQS{}
			q := test.route(newLaravelQueue(t, newTestDriver(t, client)))
			if _, err := q.Dispatch(t.Context(), test.job); err != nil {
				t.Fatal(err)
			}
			test.want.MessageBody = aws.String(`{"music":"Sail"}`)
			if got := client.sent[0]; !reflect.DeepEqual(got, &test.want) {
				t.Errorf("got %s, want %s", toJSON(got), toJSON(test.want))
			}
		})
	}
}

// If the driver sent these jobs, the receiver would lose a part of the job or run a
// different job, and nobody would see it.
func TestLaravelDispatchErrors(t *testing.T) {
	client := &fakeSQS{}
	driver := newTestDriver(t, client)
	q := newLaravelQueue(t, driver)
	push := func(payload string) error { return driver.Push(t.Context(), "music", []byte(payload), 0) }

	tests := []struct {
		name     string
		dispatch func() error
		want     string // a part of the error
	}{
		{"job of a different queue", func() error {
			_, err := q.OnQueue("music").Dispatch(t.Context(), updateJob{})
			return err
		}, `the job of the queue music is "MusicJob"`},
		{"job without data", func() error {
			return push(`{"version":1,"id":"1","job":"MusicJob","data":null}`)
		}, "no data"},
		{"chain", func() error {
			_, err := q.OnQueue("music").Chain(musicJob{}, updateJob{}).Dispatch(t.Context())
			return err
		}, `"chain"`},
		{"batch", func() error { // Laravel Go needs a database for a batch
			return push(`{"version":1,"id":"1","job":"MusicJob","data":{},"batch":"2"}`)
		}, `"batch"`},
		{"unique job", func() error {
			_, err := q.OnQueue("music").Dispatch(t.Context(), musicJob{options: &queue.Options{Unique: true}})
			return err
		}, `"unique"`},
		{"debounced job", func() error {
			_, err := q.OnQueue("music").Dispatch(t.Context(), musicJob{options: &queue.Options{DebounceFor: time.Minute}})
			return err
		}, `"debounce_id"`},
		{"delay in a FIFO queue", func() error {
			_, err := q.OnQueue("music.fifo").Delay(time.Minute).Dispatch(t.Context(), musicJob{})
			return err
		}, "DelaySeconds"},
	}
	for _, test := range tests {
		if err := test.dispatch(); err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%s: got the error %v, want %s", test.name, err, test.want)
		}
	}
	if len(client.sent) != 0 {
		t.Errorf("sent %d messages, want 0", len(client.sent))
	}
}

// The command queue:retry must give the job the same data again.
func TestLaravelRetry(t *testing.T) {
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
			client.send(t, "music", test.body)
			client.messages[0].group = "artist-7"
			driver := newTestDriver(t, client)

			failed := queue.FailedJob{Connection: testConnection, Queue: "music", Payload: reserve(t, driver, "music").Payload()}
			if err := newLaravelQueue(t, driver).Retry(t.Context(), failed); err != nil {
				t.Fatal(err)
			}
			if got := string(fields(reserve(t, driver, "music").Payload())["data"]); got != test.want {
				t.Errorf("got the data %s, want %s", got, test.want)
			}
			if got := client.messages[1].group; got != "artist-7" {
				t.Errorf("got the message group %q, want artist-7", got)
			}
		})
	}
}

// shortDelays is for the delay of one hour in the official test. SQS permits 15
// minutes.
type shortDelays struct{ *Driver }

func (s shortDelays) Push(ctx context.Context, queue string, payload []byte, delay time.Duration) error {
	return s.Driver.Push(ctx, queue, payload, min(delay, 15*time.Minute))
}

// This is the official test of Laravel Go for a queue driver.
func TestDriverContract(t *testing.T) {
	queuetest.TestDriver(t, shortDelays{newTestDriver(t, &fakeSQS{})})
}
