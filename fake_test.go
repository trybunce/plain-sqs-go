package plainsqs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

// fakeVisibility is the visibility timeout of all fake queues.
const fakeVisibility = 30 * time.Second

// fakeSQS is an SQS in memory. It keeps receive counts, receipt handles and
// visibility timeouts. As the real client does, it refuses a context that ended.
type fakeSQS struct {
	mu       sync.Mutex
	errs     map[string]error // the error that an operation returns
	sent     []*sqs.SendMessageInput
	received []*sqs.ReceiveMessageInput
	messages []*fakeMessage
	nextID   int
}

type fakeMessage struct {
	url, id, body string
	receives      int
	visibleAt     time.Time
}

func (m *fakeMessage) receipt() string {
	return fmt.Sprintf("%s-receipt-%d", m.id, m.receives)
}

func (f *fakeSQS) SendMessage(ctx context.Context, in *sqs.SendMessageInput, _ ...func(*sqs.Options)) (*sqs.SendMessageOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := cmp.Or(ctx.Err(), f.errs["SendMessage"]); err != nil {
		return nil, err
	}
	f.nextID++
	id := fmt.Sprintf("id-%d", f.nextID)
	f.sent = append(f.sent, in)
	f.messages = append(f.messages, &fakeMessage{
		url:       *in.QueueUrl,
		id:        id,
		body:      *in.MessageBody,
		visibleAt: time.Now().Add(time.Duration(in.DelaySeconds) * time.Second),
	})
	return &sqs.SendMessageOutput{MessageId: &id}, nil
}

func (f *fakeSQS) ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, _ ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := cmp.Or(ctx.Err(), f.errs["ReceiveMessage"]); err != nil {
		return nil, err
	}
	f.received = append(f.received, in)
	for _, m := range f.messages {
		if m.url != *in.QueueUrl || m.visibleAt.After(time.Now()) {
			continue
		}
		m.receives++
		m.visibleAt = time.Now().Add(fakeVisibility)
		message := types.Message{MessageId: &m.id, Body: &m.body, ReceiptHandle: aws.String(m.receipt())}
		if slices.Contains(in.MessageSystemAttributeNames, types.MessageSystemAttributeNameApproximateReceiveCount) {
			message.Attributes = map[string]string{"ApproximateReceiveCount": strconv.Itoa(m.receives)}
		}
		return &sqs.ReceiveMessageOutput{Messages: []types.Message{message}}, nil
	}
	return &sqs.ReceiveMessageOutput{}, nil
}

func (f *fakeSQS) DeleteMessage(ctx context.Context, in *sqs.DeleteMessageInput, _ ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := cmp.Or(ctx.Err(), f.errs["DeleteMessage"]); err != nil {
		return nil, err
	}
	i, err := f.find(*in.QueueUrl, *in.ReceiptHandle)
	if err != nil {
		return nil, err
	}
	f.messages = slices.Delete(f.messages, i, i+1)
	return &sqs.DeleteMessageOutput{}, nil
}

func (f *fakeSQS) ChangeMessageVisibility(ctx context.Context, in *sqs.ChangeMessageVisibilityInput, _ ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := cmp.Or(ctx.Err(), f.errs["ChangeMessageVisibility"]); err != nil {
		return nil, err
	}
	i, err := f.find(*in.QueueUrl, *in.ReceiptHandle)
	if err != nil {
		return nil, err
	}
	f.messages[i].visibleAt = time.Now().Add(time.Duration(in.VisibilityTimeout) * time.Second)
	return &sqs.ChangeMessageVisibilityOutput{}, nil
}

func (f *fakeSQS) GetQueueAttributes(ctx context.Context, in *sqs.GetQueueAttributesInput, _ ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := cmp.Or(ctx.Err(), f.errs["GetQueueAttributes"]); err != nil {
		return nil, err
	}
	counts := map[types.QueueAttributeName]int{}
	for _, m := range f.messages {
		switch {
		case m.url != *in.QueueUrl:
		case !m.visibleAt.After(time.Now()):
			counts[types.QueueAttributeNameApproximateNumberOfMessages]++
		case m.receives == 0:
			counts[types.QueueAttributeNameApproximateNumberOfMessagesDelayed]++
		default:
			counts[types.QueueAttributeNameApproximateNumberOfMessagesNotVisible]++
		}
	}
	attributes := map[string]string{}
	for _, name := range in.AttributeNames {
		attributes[string(name)] = strconv.Itoa(counts[name])
	}
	return &sqs.GetQueueAttributesOutput{Attributes: attributes}, nil
}

func (f *fakeSQS) PurgeQueue(ctx context.Context, in *sqs.PurgeQueueInput, _ ...func(*sqs.Options)) (*sqs.PurgeQueueOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := cmp.Or(ctx.Err(), f.errs["PurgeQueue"]); err != nil {
		return nil, err
	}
	f.messages = slices.DeleteFunc(f.messages, func(m *fakeMessage) bool { return m.url == *in.QueueUrl })
	return &sqs.PurgeQueueOutput{}, nil
}

func (f *fakeSQS) find(url, receipt string) (int, error) {
	i := slices.IndexFunc(f.messages, func(m *fakeMessage) bool {
		return m.url == url && m.receipt() == receipt
	})
	if i < 0 {
		return 0, errors.New("ReceiptHandleIsInvalid")
	}
	return i, nil
}

// newTestDriver returns a driver with the default queue "updates". The queue
// "music" has the handler MusicJob.
func newTestDriver(t *testing.T, client SQSAPI) *Driver {
	t.Helper()
	driver, err := New(client, Config{
		Prefix:         testPrefix,
		Queue:          "updates",
		Handlers:       map[string]string{"music": "MusicJob"},
		DefaultHandler: `App\Jobs\HandlerJob`,
	})
	if err != nil {
		t.Fatal(err)
	}
	return driver
}

// send puts a message in a queue as a different application does it.
func (f *fakeSQS) send(t *testing.T, queue, body string) {
	t.Helper()
	if _, err := f.SendMessage(t.Context(), &sqs.SendMessageInput{
		QueueUrl:    aws.String(testPrefix + "/" + queue),
		MessageBody: &body,
	}); err != nil {
		t.Fatal(err)
	}
}
