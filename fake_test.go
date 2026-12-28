package plainsqs

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"
)

// fakeVisibility is the visibility timeout of all fake queues, for a receive
// request that does not set one.
const fakeVisibility = 5 * time.Second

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
	url, id, body, group                   string
	receives                               int
	firstReceivedAt, receivedAt, visibleAt time.Time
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
	if in.DelaySeconds > 15*60 || in.DelaySeconds > 0 && strings.HasSuffix(*in.QueueUrl, ".fifo") {
		return nil, invalidParameter(fmt.Sprintf("Value %d for parameter DelaySeconds is invalid.", in.DelaySeconds))
	}
	f.nextID++
	id := fmt.Sprintf("id-%d", f.nextID)
	f.sent = append(f.sent, in)
	f.messages = append(f.messages, &fakeMessage{
		url:       *in.QueueUrl,
		id:        id,
		body:      *in.MessageBody,
		group:     aws.ToString(in.MessageGroupId),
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
		m.receivedAt = time.Now()
		if m.receives == 1 {
			m.firstReceivedAt = m.receivedAt
		}
		m.visibleAt = m.receivedAt.Add(cmp.Or(time.Duration(in.VisibilityTimeout)*time.Second, fakeVisibility))
		message := types.Message{MessageId: &m.id, Body: &m.body, ReceiptHandle: aws.String(m.receipt()), Attributes: map[string]string{}}
		for name, value := range map[types.MessageSystemAttributeName]string{
			types.MessageSystemAttributeNameApproximateReceiveCount:          strconv.Itoa(m.receives),
			types.MessageSystemAttributeNameApproximateFirstReceiveTimestamp: strconv.FormatInt(m.firstReceivedAt.UnixMilli(), 10),
			types.MessageSystemAttributeNameMessageGroupId:                   m.group,
		} {
			if value != "" && slices.Contains(in.MessageSystemAttributeNames, name) {
				message.Attributes[string(name)] = value
			}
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
	m, visibleAt := f.messages[i], time.Now().Add(time.Duration(in.VisibilityTimeout)*time.Second)
	if !m.visibleAt.After(time.Now()) {
		return nil, &types.MessageNotInflight{}
	}
	if visibleAt.Sub(m.receivedAt) > 12*time.Hour {
		return nil, invalidParameter("Total VisibilityTimeout for the message is beyond the limit [43200 seconds]")
	}
	m.visibleAt = visibleAt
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
		return 0, &types.ReceiptHandleIsInvalid{}
	}
	return i, nil
}

func invalidParameter(message string) error {
	return &smithy.GenericAPIError{Code: "InvalidParameterValue", Message: message}
}

// newTestDriver returns a driver with the default queue "updates". The queues
// "music" and "music.fifo" have the handler MusicJob.
func newTestDriver(t *testing.T, client SQSAPI) *Driver {
	t.Helper()
	driver, err := New(client, Config{
		Prefix:         testPrefix,
		Queue:          "updates",
		Handlers:       map[string]string{"music": "MusicJob", "music.fifo": "MusicJob"},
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
