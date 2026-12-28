package plainsqs

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"
	"go.laravel.com/queue"
)

// maxHidden is the longest time that SQS hides a message after its delivery: 12
// hours. The 2 seconds are for the time between SQS and this computer.
const maxHidden = 12*time.Hour - 2*time.Second

// job is a message that a worker reserved.
type job struct {
	client   SQSAPI
	queueURL string
	queue    string
	message  types.Message
	received time.Time
	attempts int
	payload  []byte
}

func newJob(client SQSAPI, queueURL, name, handler string, message types.Message) (*job, error) {
	j := &job{client: client, queueURL: queueURL, queue: name, message: message, received: time.Now()}

	var err error
	if j.attempts, err = strconv.Atoi(message.Attributes["ApproximateReceiveCount"]); err != nil {
		return nil, fmt.Errorf("plainsqs: message %s has no ApproximateReceiveCount: %w", j.id(), err)
	}
	// RetryFor of a job counts from this time. SentTimestamp would be wrong: after a
	// long stop of all workers, the old messages would fail and their jobs not run.
	firstReceive, err := strconv.ParseInt(message.Attributes["ApproximateFirstReceiveTimestamp"], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("plainsqs: message %s has no ApproximateFirstReceiveTimestamp: %w", j.id(), err)
	}

	body := aws.ToString(message.Body)
	data := handlerData(body)
	if data == nil {
		j.payload = unreadable(body)
		return j, nil
	}
	j.payload, err = encode(queuedJob{
		Version:      payloadVersion,
		ID:           j.id(),
		Job:          handler,
		Data:         data,
		DispatchedAt: firstReceive / 1000,
		Group:        message.Attributes["MessageGroupId"],
	})
	if err != nil { // the body has the maximum depth of JSON in Go, and the job adds one level
		j.payload = unreadable(body)
	}
	return j, nil
}

func (j *job) id() string { return aws.ToString(j.message.MessageId) }

func (j *job) Queue() string   { return j.queue }
func (j *job) Payload() []byte { return j.payload }
func (j *job) Attempts() int   { return j.attempts }

func (j *job) Renew(ctx context.Context) (bool, error) {
	return j.hide(ctx, queue.Lease)
}

func (j *job) Release(ctx context.Context, delay time.Duration) (bool, error) {
	return j.hide(ctx, min(delay, maxHidden-time.Since(j.received)))
}

func (j *job) Delete(ctx context.Context) (bool, error) {
	_, err := j.client.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      &j.queueURL,
		ReceiptHandle: j.message.ReceiptHandle,
	})
	return j.held(err)
}

// hide makes the message available again after the given time.
func (j *job) hide(ctx context.Context, d time.Duration) (bool, error) {
	_, err := j.client.ChangeMessageVisibility(ctx, &sqs.ChangeMessageVisibilityInput{
		QueueUrl:          &j.queueURL,
		ReceiptHandle:     j.message.ReceiptHandle,
		VisibilityTimeout: seconds(d),
	})
	return j.held(err)
}

// held reports whether the worker still had the message when SQS returned err.
func (j *job) held(err error) (bool, error) {
	if err == nil {
		return true, nil
	}
	if api, ok := errors.AsType[smithy.APIError](err); ok {
		switch api.ErrorCode() {
		case "ReceiptHandleIsInvalid", "MessageNotInflight", "AWS.SimpleQueueService.MessageNotInflight":
			return false, nil
		case "InvalidParameterValue": // SQS also returns this code for other parameters
			if strings.Contains(api.ErrorMessage(), "ReceiptHandle") {
				return false, nil
			}
		}
	}
	return false, fmt.Errorf("plainsqs: message %s: %w", j.id(), err)
}
