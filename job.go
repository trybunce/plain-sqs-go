package plainsqs

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

// Job is a message that Pop received. It is not safe for concurrent use.
type Job struct {
	client   SQSAPI
	queueURL string
	handler  string
	message  types.Message
	attempts int
	data     json.RawMessage
	dataErr  error
	rawBody  []byte

	// The worker reads these values after the handler returns.
	deleted  bool
	released bool
	failErr  error
}

func newJob(client SQSAPI, queueURL, handler string, message types.Message) (*Job, error) {
	job := &Job{client: client, queueURL: queueURL, handler: handler, message: message}

	var err error
	if job.attempts, err = strconv.Atoi(message.Attributes["ApproximateReceiveCount"]); err != nil {
		return nil, fmt.Errorf("plainsqs: message %s has no ApproximateReceiveCount: %w", job.ID(), err)
	}
	job.data, job.dataErr = handlerData(job.OriginalBody())
	job.rawBody, err = encode(envelope{Job: handler + "@handle", Data: job.data, UUID: job.ID()})
	if err != nil {
		return nil, fmt.Errorf("plainsqs: encode message %s: %w", job.ID(), err)
	}
	return job, nil
}

// ID returns the SQS message ID. It is also the uuid in RawBody.
func (j *Job) ID() string { return aws.ToString(j.message.MessageId) }

// QueueURL returns the URL of the queue that the message came from.
func (j *Job) QueueURL() string { return j.queueURL }

// Attempts returns the number of times that SQS delivered the message.
func (j *Job) Attempts() int { return j.attempts }

// Data returns the JSON that the handler gets: the value of the key "data" if
// it is set, or the full body. The error is ErrInvalidBody.
func (j *Job) Data() (json.RawMessage, error) { return j.data, j.dataErr }

// RawBody returns the same JSON as getRawBody() in PHP:
// {"job": "<handler>@handle", "data": ..., "uuid": "<message ID>"}.
// Laravel keeps this text in failed_jobs, and PushRaw can send it again.
func (j *Job) RawBody() []byte { return j.rawBody }

// OriginalBody returns the message body as SQS delivered it.
func (j *Job) OriginalBody() string { return aws.ToString(j.message.Body) }

// Delete removes the message from the queue. A second call has no effect.
func (j *Job) Delete(ctx context.Context) error {
	if j.deleted {
		return nil
	}
	_, err := j.client.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      &j.queueURL,
		ReceiptHandle: j.message.ReceiptHandle,
	})
	if err != nil {
		return fmt.Errorf("plainsqs: delete message %s: %w", j.ID(), err)
	}
	j.deleted = true
	return nil
}

// Release makes the message available again after the delay. SQS returns an error
// if the delay ends more than 12 hours after the delivery. The next delivery is a
// new attempt, so the handler gets the message again only if Worker.Tries permits
// it.
func (j *Job) Release(ctx context.Context, delay time.Duration) error {
	// Set this also if the call fails. The worker must not delete the message,
	// and SQS delivers it again after the visibility timeout.
	j.released = true
	_, err := j.client.ChangeMessageVisibility(ctx, &sqs.ChangeMessageVisibilityInput{
		QueueUrl:          &j.queueURL,
		ReceiptHandle:     j.message.ReceiptHandle,
		VisibilityTimeout: seconds(delay),
	})
	if err != nil {
		return fmt.Errorf("plainsqs: release message %s: %w", j.ID(), err)
	}
	return nil
}

// Fail marks the message as failed. After the handler returns, the worker gives
// the message to OnFailed and deletes it, also if there are more tries. If err is
// nil, the error is ErrManuallyFailed.
//
// As in PHP, only the first call has an effect, and Fail has no effect after
// Delete.
func (j *Job) Fail(err error) {
	if j.deleted || j.failErr != nil {
		return
	}
	if err == nil {
		err = ErrManuallyFailed
	}
	j.failErr = err
}
