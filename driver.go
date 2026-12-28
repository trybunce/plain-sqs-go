// Package plainsqs is a queue driver for Laravel Go that reads and sends plain JSON
// messages with Amazon SQS. Add it in the function Register of your
// laravel.Options:
//
//	driver, err := plainsqs.Connect(context.Background(), plainsqs.Config{
//		Prefix:         "https://sqs.eu-west-1.amazonaws.com/123456789012",
//		Handlers:       map[string]string{"music": "MusicJob"},
//		DefaultHandler: "UpdateJob",
//	})
//	if err != nil {
//		return err
//	}
//	app.QueueConnection("sqs-plain", queue.Connection{Driver: driver, Queue: "updates"})
//
// It is a Go port of the PHP package dusterio/laravel-plain-sqs. PHP and Go
// applications can use the same queues at the same time.
package plainsqs

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"go.laravel.com/queue"
)

// SQSAPI is the part of *sqs.Client that this package uses.
type SQSAPI interface {
	SendMessage(context.Context, *sqs.SendMessageInput, ...func(*sqs.Options)) (*sqs.SendMessageOutput, error)
	ReceiveMessage(context.Context, *sqs.ReceiveMessageInput, ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error)
	DeleteMessage(context.Context, *sqs.DeleteMessageInput, ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error)
	ChangeMessageVisibility(context.Context, *sqs.ChangeMessageVisibilityInput, ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityOutput, error)
	GetQueueAttributes(context.Context, *sqs.GetQueueAttributesInput, ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error)
	PurgeQueue(context.Context, *sqs.PurgeQueueInput, ...func(*sqs.Options)) (*sqs.PurgeQueueOutput, error)
}

var (
	_ queue.Driver = (*Driver)(nil)
	_ queue.Sizer  = (*Driver)(nil)
)

// Driver is a queue driver for Laravel Go. It is safe for concurrent use.
type Driver struct {
	client SQSAPI
	cfg    Config
}

// New returns a Driver that uses your SQS client. Give the client an HTTP timeout
// of 30 seconds. Without it, a request with no answer does not stop, and the worker
// loses its reservation of the message.
//
// New returns an error if this version of Laravel Go cannot read the jobs of the
// driver, because its worker would delete each message.
func New(client SQSAPI, cfg Config) (*Driver, error) {
	if cfg.DefaultHandler == "" {
		return nil, errors.New("plainsqs: Config.DefaultHandler is empty")
	}
	for name, job := range cfg.Handlers {
		if strings.ContainsAny(name, "/:") { // it never matches, so the default job would run
			return nil, fmt.Errorf("plainsqs: Config.Handlers: %q is a URL or an ARN: use the queue name", name)
		}
		if job == "" {
			return nil, fmt.Errorf("plainsqs: Config.Handlers: the queue %q has no job name", name)
		}
	}
	if err := checkFormat(payloadVersion); err != nil {
		return nil, err
	}
	cfg.Key, cfg.Secret, cfg.Token = "", "", "" // do not keep secrets that a log could show
	cfg.Handlers = maps.Clone(cfg.Handlers)
	return &Driver{client: client, cfg: cfg}, nil
}

// DispatcherJob is a message for Dispatch.
type DispatcherJob struct {
	// Data is the value to send. The package encodes it with encoding/json.
	// Use json.RawMessage for data that is JSON text.
	//
	// A nil slice or map is null in JSON, and the receiver then gets the full
	// message. Send an empty slice or map.
	Data any

	// Plain sends only Data. If it is false, the message is
	// {"job": Config.DefaultHandler, "data": Data}.
	//
	// As in PHP, if plain data is an object with the keys "job" and "data", the
	// message is only the value of "data".
	Plain bool

	// Queue is a queue name or a full URL. The default is Config.Queue.
	Queue string

	// Delay is the time before SQS delivers the message. The maximum is 15
	// minutes. SQS does not permit it for a FIFO queue, and then it has no effect.
	Delay time.Duration

	// MessageGroupID is the message group. The default for a FIFO queue is the
	// queue name, so SQS delivers its messages one after the other.
	MessageGroupID string

	// DeduplicationID is only for a FIFO queue. The default is a random ID, so
	// SQS sees each message as a new message.
	DeduplicationID string
}

// Dispatch sends a message in one of the two formats of the PHP package, and
// returns the SQS message ID.
func (d *Driver) Dispatch(ctx context.Context, job DispatcherJob) (messageID string, err error) {
	url, err := d.cfg.queueURL(job.Queue)
	if err != nil {
		return "", err
	}
	body, err := job.body(d.cfg.DefaultHandler)
	if err != nil {
		return "", fmt.Errorf("plainsqs: encode message: %w", err)
	}
	if isFIFO(url) {
		job.Delay = 0
	}
	return d.send(ctx, url, body, job)
}

func (job DispatcherJob) body(defaultHandler string) (string, error) {
	data, err := encode(job.Data)
	if err != nil {
		return "", err
	}
	if job.Plain {
		return string(unwrap(data)), nil
	}
	message, err := encode(envelope{Job: defaultHandler, Data: data})
	return string(message), err
}

// send uses only the delay, the message group and the deduplication ID of the
// options.
func (d *Driver) send(ctx context.Context, url, body string, options DispatcherJob) (messageID string, err error) {
	input := &sqs.SendMessageInput{QueueUrl: &url, MessageBody: &body, DelaySeconds: seconds(options.Delay)}
	if isFIFO(url) {
		options.MessageGroupID = cmp.Or(options.MessageGroupID, queueName(url))
		options.DeduplicationID = cmp.Or(options.DeduplicationID, rand.Text())
		input.MessageDeduplicationId = &options.DeduplicationID
	}
	if options.MessageGroupID != "" {
		input.MessageGroupId = &options.MessageGroupID
	}
	output, err := d.client.SendMessage(ctx, input)
	if err != nil {
		return "", fmt.Errorf("plainsqs: send message to %s: %w", url, err)
	}
	return aws.ToString(output.MessageId), nil
}

// Push sends a job of Laravel Go as a plain message: only the data of the job. You
// can also give it the payload of a failed job of the PHP package. If the payload is
// not a job, Push sends the full payload.
//
// Push returns an error for a job that is not the job of the queue, because the
// receiver would run a different job. It also returns an error for a job without
// data, a chain, a batch, a unique job and a debounced job, because the receiver
// could not complete them.
func (d *Driver) Push(ctx context.Context, name string, payload []byte, delay time.Duration) error {
	url, err := d.cfg.queueURL(name)
	if err != nil {
		return err
	}
	options := DispatcherJob{Delay: delay}
	if job := fields(payload); isset(job["version"]) && isset(job["job"]) { // from Laravel Go, not from PHP
		if handler := d.cfg.handlerName(url); text(job["job"]) != handler {
			return fmt.Errorf("plainsqs: the job of the queue %s is %q, not %s: use a different queue or connection, or change Config.Handlers",
				queueName(url), handler, job["job"])
		}
		if !isset(job["data"]) {
			return fmt.Errorf("plainsqs: the job %s has no data", job["job"])
		}
		for _, key := range []string{"chain", "batch", "unique", "debounce_id"} {
			if isset(job[key]) {
				return fmt.Errorf("plainsqs: the job %s has the key %q, and a plain message cannot keep it", job["job"], key)
			}
		}
		options.MessageGroupID = text(job["group"])
		options.DeduplicationID = text(job["deduplication_id"])
	}
	_, err = d.send(ctx, url, string(unwrap(payload)), options)
	return err
}

// Reserve receives a message from the first queue that has one. It returns nil if
// all queues are empty. Each queue is a name or a full URL.
//
// The worker gets the message as a job of Laravel Go. The name of the job is the
// handler of the queue. The data of the job is the value of the key "data" if it
// is set, or the full message. The ID of the job is the SQS message ID.
//
// If the message is null or is not valid JSON, the worker gets the text, and a
// broken object as a JSON string. Laravel Go cannot read it, so the job fails, and
// failed_jobs keeps the text.
//
// After an error, Reserve looks in the next queue. It returns the error if no queue
// has a message. If a queue has one, the error goes to the log, because the worker
// does not run a job that comes with an error.
//
// If ctx ends, Reserve completes the request in progress. SQS counts a delivery as
// a try, also if nobody gets the answer, and the default is only one try.
func (d *Driver) Reserve(ctx context.Context, queues []string) (queue.Reserved, error) {
	var errs error
	for _, name := range queues {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		job, err := d.receive(context.WithoutCancel(ctx), name)
		if job != nil {
			if errs != nil {
				slog.WarnContext(ctx, "a queue with a higher priority has an error", "error", errs)
			}
			return job, nil
		}
		errs = errors.Join(errs, err)
	}
	return nil, errs
}

func (d *Driver) receive(ctx context.Context, name string) (*job, error) {
	url, err := d.cfg.queueURL(name)
	if err != nil {
		return nil, err
	}
	output, err := d.client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:          &url,
		VisibilityTimeout: seconds(queue.Lease),
		MessageSystemAttributeNames: []types.MessageSystemAttributeName{
			types.MessageSystemAttributeNameApproximateReceiveCount,
			types.MessageSystemAttributeNameApproximateFirstReceiveTimestamp,
			types.MessageSystemAttributeNameMessageGroupId,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("plainsqs: receive message from %s: %w", url, err)
	}
	if len(output.Messages) == 0 {
		return nil, nil
	}
	return newJob(d.client, url, name, d.cfg.handlerName(url), output.Messages[0])
}

// Sizes returns the approximate numbers of messages in a queue.
func (d *Driver) Sizes(ctx context.Context, name string) (queue.Sizes, error) {
	url, err := d.cfg.queueURL(name)
	if err != nil {
		return queue.Sizes{}, err
	}
	var sizes queue.Sizes
	counts := map[types.QueueAttributeName]*int64{
		types.QueueAttributeNameApproximateNumberOfMessages:           &sizes.Pending,
		types.QueueAttributeNameApproximateNumberOfMessagesDelayed:    &sizes.Delayed,
		types.QueueAttributeNameApproximateNumberOfMessagesNotVisible: &sizes.Reserved,
	}
	output, err := d.client.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl:       &url,
		AttributeNames: slices.Collect(maps.Keys(counts)),
	})
	if err != nil {
		return queue.Sizes{}, fmt.Errorf("plainsqs: get sizes of %s: %w", url, err)
	}
	for attribute, count := range counts {
		if *count, err = strconv.ParseInt(output.Attributes[string(attribute)], 10, 64); err != nil {
			return queue.Sizes{}, fmt.Errorf("plainsqs: get sizes of %s: %s: %w", url, attribute, err)
		}
	}
	return sizes, nil
}

// Clear deletes all messages in a queue. It returns the approximate number of
// messages before the delete. SQS permits this only one time in 60 seconds.
func (d *Driver) Clear(ctx context.Context, name string) (int64, error) {
	sizes, err := d.Sizes(ctx, name)
	if err != nil {
		return 0, err
	}
	url, err := d.cfg.queueURL(name)
	if err != nil {
		return 0, err
	}
	if _, err := d.client.PurgeQueue(ctx, &sqs.PurgeQueueInput{QueueUrl: &url}); err != nil {
		return 0, fmt.Errorf("plainsqs: clear %s: %w", url, err)
	}
	return sizes.Total(), nil
}

// seconds rounds up, so SQS never waits less than the given time.
func seconds(d time.Duration) int32 {
	return int32(max(0, math.Ceil(d.Seconds())))
}
