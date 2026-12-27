package plainsqs

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"
)

var (
	// ErrMaxAttempts means that SQS delivered a message more than Worker.Tries
	// times. The handler does not run again.
	ErrMaxAttempts = errors.New("plainsqs: too many attempts")

	// ErrTimeout means that a handler returned an error after Worker.Timeout.
	ErrTimeout = errors.New("plainsqs: timeout")

	// ErrManuallyFailed is the error of a message after Job.Fail(nil).
	ErrManuallyFailed = errors.New("plainsqs: handler marked the message as failed")
)

// Handler handles the messages of one or more queues.
//
// If Handle returns nil, the worker deletes the message. If it returns an error
// or panics, the worker releases the message for the next try, or fails it after
// the last try. If Handle calls Job.Release and returns nil, the message stays in
// the queue.
type Handler interface {
	Handle(ctx context.Context, job *Job, data json.RawMessage) error
}

// HandlerFunc is a function that is a Handler.
type HandlerFunc func(ctx context.Context, job *Job, data json.RawMessage) error

// Handle calls f.
func (f HandlerFunc) Handle(ctx context.Context, job *Job, data json.RawMessage) error {
	return f(ctx, job, data)
}

// FailedHandler is an optional interface of a Handler. The worker calls Failed
// after OnFailed, and only if OnFailed returns nil. If the worker cannot delete
// the message, it calls Failed again. The data is nil if the message body is not
// valid.
type FailedHandler interface {
	Failed(ctx context.Context, job *Job, data json.RawMessage, err error)
}

// FailedJob is a message that the worker does not try again. It has the columns
// of the table failed_jobs in Laravel, and OriginalBody.
type FailedJob struct {
	UUID       string // the SQS message ID
	Connection string // Config.Connection
	Queue      string // the queue URL
	Payload    []byte // Job.RawBody, which PushRaw can send again
	Exception  error
	FailedAt   time.Time

	// OriginalBody is the message body as SQS delivered it. For a body that is
	// not valid JSON, the data in Payload is null, and this is the only copy.
	OriginalBody string
}

// Worker receives messages and gives them to handlers. Do not change a Worker
// while Run or ProcessNext is in progress.
type Worker struct {
	// Queues are queue names or full URLs. The first queue has the highest
	// priority.
	Queues []string

	// Tries is the maximum number of attempts for a message. Each delivery is one
	// attempt, also after Job.Release. 0 is no limit.
	Tries int

	// Backoff is the delay before the next try after an error. The first value is
	// for the first attempt, and the last value is for all other attempts.
	Backoff []time.Duration

	// Timeout is the time limit of a handler. 0 is no limit. At the timeout, the
	// context of the handler ends, and the handler must return. The timeout must
	// be shorter than the visibility timeout of the queue. If it is not, SQS
	// delivers the message again while the handler runs.
	//
	// Failed and OnFailed each have the same time limit.
	Timeout time.Duration

	// Sleep is the wait time of Run when all queues are empty. After a receive
	// error, Run waits 1 second more.
	Sleep time.Duration

	// OnFailed keeps a failed message, for example in the table failed_jobs. It is
	// necessary, because the worker then deletes the message from SQS. If OnFailed
	// returns an error, the message stays in SQS and comes back after the
	// visibility timeout. The next Exception can then be ErrMaxAttempts, but Logger
	// has the first error.
	//
	// OnFailed can get the same message again, for example if the delete call
	// fails. For a table with a unique uuid, ignore a row that is already there.
	OnFailed func(ctx context.Context, job FailedJob) error

	// Logger gets the errors, but not the message bodies. nil is slog.Default().
	Logger *slog.Logger

	queue    *Queue
	handlers map[string]Handler
}

// NewWorker returns a worker with the defaults of queue:work in Laravel: the
// default queue, 1 try, no backoff, a timeout of 60 seconds and a sleep of 3
// seconds.
func NewWorker(queue *Queue) *Worker {
	return &Worker{
		Queues:   []string{queue.cfg.Queue},
		Tries:    1,
		Timeout:  60 * time.Second,
		Sleep:    3 * time.Second,
		queue:    queue,
		handlers: map[string]Handler{},
	}
}

// Register sets the handler for a handler name in Config.
func (w *Worker) Register(handlerName string, handler Handler) {
	w.handlers[handlerName] = handler
}

// Run handles messages until ctx ends, as queue:work does. It then completes the
// message in progress and returns nil. It returns an error only for a mistake in
// the setup. A receive error goes to Logger, and Run tries again.
//
// To handle more messages at the same time, call Run in more goroutines. The
// handlers and OnFailed must then be safe for concurrent use.
func (w *Worker) Run(ctx context.Context) error {
	if err := w.validate(); err != nil {
		return err
	}
	for ctx.Err() == nil {
		found, err := w.next(ctx)
		if err != nil {
			w.logger().ErrorContext(ctx, "plainsqs: receive error", "error", err)
			sleep(ctx, time.Second)
		}
		if !found {
			sleep(ctx, w.Sleep)
		}
	}
	return nil
}

// ProcessNext handles one message, as queue:work --once does. But it applies
// Timeout, and it does not wait if it finds no message. found is false if no
// queue gave a message or if ctx ended.
//
// The error is a setup error or a receive error. After a receive error, the
// worker looks in the next queue, so found can also be true. The error of a
// handler goes to Logger, and after the last try to OnFailed.
func (w *Worker) ProcessNext(ctx context.Context) (found bool, err error) {
	if err := w.validate(); err != nil {
		return false, err
	}
	return w.next(ctx)
}

// validate finds the mistakes that would lose messages.
func (w *Worker) validate() error {
	if w.OnFailed == nil {
		return errors.New("plainsqs: Worker.OnFailed is nil")
	}
	if len(w.Queues) == 0 {
		return errors.New("plainsqs: Worker.Queues is empty")
	}
	for _, queue := range w.Queues {
		url, err := w.queue.cfg.queueURL(queue)
		if err != nil {
			return err
		}
		if name := w.queue.cfg.handlerName(url); w.handlers[name] == nil {
			return fmt.Errorf("plainsqs: queue %s: handler %q is not registered", url, name)
		}
	}
	return nil
}

// next handles the first message that it finds. When ctx ends, it completes the
// call or the handler that is in progress. If it did not, the message would lose
// one attempt.
func (w *Worker) next(ctx context.Context) (found bool, err error) {
	for _, queue := range w.Queues {
		if ctx.Err() != nil {
			break
		}
		job, popErr := w.queue.Pop(context.WithoutCancel(ctx), queue)
		if popErr != nil {
			err = errors.Join(err, popErr) // the next queue can still work
			continue
		}
		if job != nil {
			w.process(context.WithoutCancel(ctx), job)
			return true, err
		}
	}
	return false, err
}

func (w *Worker) process(ctx context.Context, job *Job) {
	err := w.handle(ctx, job)
	if err = errors.Join(err, job.failErr, w.settle(ctx, job, err)); err != nil {
		w.logger().ErrorContext(ctx, "plainsqs: message error",
			"message_id", job.ID(), "queue", job.queueURL, "attempt", job.attempts,
			"released", job.released, "deleted", job.deleted, "error", err)
	}
}

func (w *Worker) logger() *slog.Logger {
	return cmp.Or(w.Logger, slog.Default())
}

// handle runs the handler, or returns the reason why the handler must not run.
func (w *Worker) handle(ctx context.Context, job *Job) error {
	if w.Tries > 0 && job.attempts > w.Tries {
		return ErrMaxAttempts
	}
	if job.dataErr != nil {
		return job.dataErr
	}
	return w.call(ctx, func(ctx context.Context) error {
		return w.handlers[job.handler].Handle(ctx, job, job.data)
	})
}

// settle tells SQS what to do with a message after the handler returned err.
func (w *Worker) settle(ctx context.Context, job *Job, err error) error {
	lastTry := w.Tries > 0 && job.attempts >= w.Tries
	switch {
	case job.failErr != nil:
		return w.fail(ctx, job, job.failErr)
	case job.deleted:
		return nil
	case err != nil && lastTry:
		return w.fail(ctx, job, err)
	case job.released, errors.Is(err, ErrTimeout):
		return nil // SQS delivers the message again
	case err != nil:
		return job.Release(ctx, w.backoff(job.attempts))
	default:
		return job.Delete(ctx)
	}
}

// backoff returns the delay after an attempt. The first attempt is 1.
func (w *Worker) backoff(attempt int) time.Duration {
	if len(w.Backoff) == 0 {
		return 0
	}
	return w.Backoff[min(max(attempt, 1), len(w.Backoff))-1]
}

// fail gives the message to OnFailed and Failed, and then deletes it.
func (w *Worker) fail(ctx context.Context, job *Job, cause error) error {
	err := w.call(ctx, func(ctx context.Context) error {
		return w.OnFailed(ctx, FailedJob{
			UUID:         job.ID(),
			Connection:   w.queue.cfg.Connection,
			Queue:        job.queueURL,
			Payload:      job.rawBody,
			Exception:    cause,
			FailedAt:     time.Now(),
			OriginalBody: job.OriginalBody(),
		})
	})
	if err != nil {
		// Do not delete the message, because SQS has the only copy.
		return fmt.Errorf("plainsqs: OnFailed: %w", err)
	}
	if handler, ok := w.handlers[job.handler].(FailedHandler); ok {
		err = w.call(ctx, func(ctx context.Context) error {
			handler.Failed(ctx, job, job.data, cause)
			return nil
		})
	}
	return errors.Join(err, job.Delete(ctx))
}

// sleep waits for d, or until ctx ends.
func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// call runs a function of the user with the timeout. It makes an error from a
// panic, so one message cannot stop the worker.
func (w *Worker) call(ctx context.Context, function func(context.Context) error) (err error) {
	if w.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, w.Timeout)
		defer cancel()
	}
	defer func() {
		if value := recover(); value != nil {
			err = fmt.Errorf("plainsqs: panic: %v\n%s", value, debug.Stack())
		}
		if err != nil && ctx.Err() != nil {
			err = fmt.Errorf("%w: %w", ErrTimeout, err)
		}
	}()
	return function(ctx)
}
