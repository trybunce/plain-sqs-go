// Package plainsqs sends and receives plain JSON messages with Amazon SQS.
//
// It is a Go port of the PHP package dusterio/laravel-plain-sqs. PHP and Go
// applications can use the same queues at the same time.
package plainsqs

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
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

// Queue is a connection to SQS. It is safe for concurrent use.
type Queue struct {
	client SQSAPI
	cfg    Config
}

// NewQueue returns a Queue that uses your SQS client. Give the client an HTTP
// timeout, because the worker does not stop a call that is in progress.
func NewQueue(client SQSAPI, cfg Config) (*Queue, error) {
	if cfg.DefaultHandler == "" {
		return nil, errors.New("plainsqs: Config.DefaultHandler is empty")
	}
	if cfg.Connection == "" {
		cfg.Connection = "sqs-plain"
	}
	cfg.Key, cfg.Secret, cfg.Token = "", "", "" // do not keep secrets that a log could show
	cfg.Handlers = maps.Clone(cfg.Handlers)
	return &Queue{client: client, cfg: cfg}, nil
}

// DispatcherJob is a message to send.
type DispatcherJob struct {
	// Data is the value to send. The package encodes it with encoding/json.
	// Use json.RawMessage for data that is JSON text.
	//
	// A nil slice or map is null in JSON, and the handler then gets the full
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

	// MessageGroupID is necessary for a FIFO queue. For a standard queue it is
	// optional.
	MessageGroupID string

	// DeduplicationID is only for a FIFO queue. The default is a random ID, so
	// SQS sees each message as a new message.
	DeduplicationID string
}

// Dispatch sends a message and returns the message ID.
func (q *Queue) Dispatch(ctx context.Context, job DispatcherJob) (messageID string, err error) {
	url, err := q.cfg.queueURL(job.Queue)
	if err != nil {
		return "", err
	}
	body, err := job.body(q.cfg.DefaultHandler)
	if err != nil {
		return "", fmt.Errorf("plainsqs: encode message: %w", err)
	}

	input := &sqs.SendMessageInput{QueueUrl: &url, MessageBody: &body}
	if job.MessageGroupID != "" {
		input.MessageGroupId = &job.MessageGroupID
	}
	if strings.HasSuffix(url, ".fifo") {
		if job.DeduplicationID == "" {
			job.DeduplicationID = rand.Text()
		}
		input.MessageDeduplicationId = &job.DeduplicationID
	} else {
		input.DelaySeconds = seconds(job.Delay)
	}

	output, err := q.client.SendMessage(ctx, input)
	if err != nil {
		return "", fmt.Errorf("plainsqs: send message to %s: %w", url, err)
	}
	return aws.ToString(output.MessageId), nil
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

// PushRaw sends JSON text to a queue. Use it to send a failed message again: it
// removes the layer that Job.RawBody adds. The queue is a name, a full URL, or
// "" for the default queue.
//
// For a FIFO queue, use Dispatch with Plain and MessageGroupID.
func (q *Queue) PushRaw(ctx context.Context, payload []byte, queue string) (messageID string, err error) {
	if !json.Valid(payload) {
		return "", errors.New("plainsqs: payload is not valid JSON")
	}
	return q.Dispatch(ctx, DispatcherJob{Data: json.RawMessage(payload), Plain: true, Queue: queue})
}

// Pop receives one message. The job is nil if SQS returns no message. The
// queue is a name, a full URL, or "" for the default queue.
//
// The attributes of the queue control the wait time and the visibility timeout.
func (q *Queue) Pop(ctx context.Context, queue string) (*Job, error) {
	url, err := q.cfg.queueURL(queue)
	if err != nil {
		return nil, err
	}
	output, err := q.client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl: &url,
		MessageSystemAttributeNames: []types.MessageSystemAttributeName{
			types.MessageSystemAttributeNameApproximateReceiveCount,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("plainsqs: receive message from %s: %w", url, err)
	}
	if len(output.Messages) == 0 {
		return nil, nil
	}
	return newJob(q.client, url, q.cfg.handlerName(url), output.Messages[0])
}

// Size returns the approximate number of messages in a queue. It includes the
// messages that have a delay and the messages that a worker has now.
func (q *Queue) Size(ctx context.Context, queue string) (int, error) {
	url, err := q.cfg.queueURL(queue)
	if err != nil {
		return 0, err
	}
	names := []types.QueueAttributeName{
		types.QueueAttributeNameApproximateNumberOfMessages,
		types.QueueAttributeNameApproximateNumberOfMessagesDelayed,
		types.QueueAttributeNameApproximateNumberOfMessagesNotVisible,
	}
	output, err := q.client.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: &url, AttributeNames: names})
	if err != nil {
		return 0, fmt.Errorf("plainsqs: get size of %s: %w", url, err)
	}
	size := 0
	for _, name := range names {
		count, err := strconv.Atoi(output.Attributes[string(name)])
		if err != nil {
			return 0, fmt.Errorf("plainsqs: get size of %s: %s: %w", url, name, err)
		}
		size += count
	}
	return size, nil
}

// Clear deletes all messages in a queue. It returns the size before the delete.
// SQS permits this only one time in 60 seconds.
func (q *Queue) Clear(ctx context.Context, queue string) (int, error) {
	size, err := q.Size(ctx, queue)
	if err != nil {
		return 0, err
	}
	url, err := q.cfg.queueURL(queue)
	if err != nil {
		return 0, err
	}
	if _, err := q.client.PurgeQueue(ctx, &sqs.PurgeQueueInput{QueueUrl: &url}); err != nil {
		return 0, fmt.Errorf("plainsqs: clear %s: %w", url, err)
	}
	return size, nil
}

// seconds rounds up, so SQS never waits less than the given time.
func seconds(d time.Duration) int32 {
	return int32(max(0, math.Ceil(d.Seconds())))
}
