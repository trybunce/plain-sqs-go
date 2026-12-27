package plainsqs

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// fakeSQS is an SQS in memory.
type fakeSQS struct {
	mu     sync.Mutex
	errs   map[string]error // the error that an operation returns
	sent   []*sqs.SendMessageInput
	nextID int
}

func (f *fakeSQS) SendMessage(_ context.Context, in *sqs.SendMessageInput, _ ...func(*sqs.Options)) (*sqs.SendMessageOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.errs["SendMessage"]; err != nil {
		return nil, err
	}
	f.nextID++
	f.sent = append(f.sent, in)
	return &sqs.SendMessageOutput{MessageId: aws.String(fmt.Sprintf("id-%d", f.nextID))}, nil
}

func newTestQueue(t *testing.T, client SQSAPI) *Queue {
	t.Helper()
	queue, err := NewQueue(client, Config{
		Prefix:         testPrefix,
		Queue:          "updates",
		Handlers:       map[string]string{"music": "MusicJob"},
		DefaultHandler: `App\Jobs\HandlerJob`,
	})
	if err != nil {
		t.Fatal(err)
	}
	return queue
}
