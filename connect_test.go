package plainsqs

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// startSQS starts an HTTP server with the JSON protocol of SQS, so a test can
// use the real SDK client. It returns the endpoint and the last request header.
func startSQS(t *testing.T, fake *fakeSQS) (endpoint string, header *http.Header) {
	t.Helper()
	header = &http.Header{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*header = r.Header.Clone()
		switch target := r.Header.Get("X-Amz-Target"); target {
		case "AmazonSQS.SendMessage":
			serve(w, r, fake.SendMessage)
		case "AmazonSQS.ReceiveMessage":
			serve(w, r, fake.ReceiveMessage)
		case "AmazonSQS.DeleteMessage":
			serve(w, r, fake.DeleteMessage)
		case "AmazonSQS.ChangeMessageVisibility":
			serve(w, r, fake.ChangeMessageVisibility)
		case "AmazonSQS.GetQueueAttributes":
			serve(w, r, fake.GetQueueAttributes)
		case "AmazonSQS.PurgeQueue":
			serve(w, r, fake.PurgeQueue)
		default:
			http.Error(w, "unknown operation "+target, http.StatusBadRequest)
		}
	}))
	t.Cleanup(server.Close)
	return server.URL, header
}

func serve[In, Out any](w http.ResponseWriter, r *http.Request, call func(context.Context, *In, ...func(*sqs.Options)) (*Out, error)) {
	var in In
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	out, err := call(r.Context(), &in)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	json.NewEncoder(w).Encode(out)
}

// setAWSEnvironment replaces the AWS settings of this computer.
func setAWSEnvironment(t *testing.T) {
	t.Helper()
	for name, value := range map[string]string{
		"AWS_ACCESS_KEY_ID":           "env-key",
		"AWS_SECRET_ACCESS_KEY":       "env-secret",
		"AWS_SESSION_TOKEN":           "env-token",
		"AWS_REGION":                  "us-east-2",
		"AWS_PROFILE":                 "",
		"AWS_CONFIG_FILE":             os.DevNull,
		"AWS_SHARED_CREDENTIALS_FILE": os.DevNull,
	} {
		t.Setenv(name, value)
	}
}

func TestConnectCredentials(t *testing.T) {
	setAWSEnvironment(t)
	tests := []struct {
		name               string
		cfg                Config
		credential, region string
		token              string
	}{
		{"static credentials", Config{Key: "key", Secret: "secret", Region: "eu-west-1"}, "key", "eu-west-1", ""},
		{"static credentials with a token", Config{Key: "key", Secret: "secret", Token: "token", Region: "eu-west-1"}, "key", "eu-west-1", "token"},
		{"no credentials", Config{Region: "eu-west-1"}, "env-key", "eu-west-1", "env-token"},
		{"key without a secret", Config{Key: "key", Region: "eu-west-1"}, "env-key", "eu-west-1", "env-token"},
		{"no region", Config{Key: "key", Secret: "secret"}, "key", "us-east-2", ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			endpoint, header := startSQS(t, &fakeSQS{})
			test.cfg.Endpoint = endpoint
			test.cfg.Prefix = testPrefix
			test.cfg.DefaultHandler = "HandlerJob"

			queue, err := Connect(t.Context(), test.cfg)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := queue.Dispatch(t.Context(), DispatcherJob{Queue: "music"}); err != nil {
				t.Fatal(err)
			}
			authorization := header.Get("Authorization")
			if !strings.Contains(authorization, "Credential="+test.credential+"/") {
				t.Errorf("got %s, want the key %s", authorization, test.credential)
			}
			if !strings.Contains(authorization, "/"+test.region+"/sqs/") {
				t.Errorf("got %s, want the region %s", authorization, test.region)
			}
			if got := header.Get("X-Amz-Security-Token"); got != test.token {
				t.Errorf("got the token %q, want %q", got, test.token)
			}
		})
	}
}

// The worker does not stop a call that is in progress. Without this timeout, one
// lost connection can stop the worker forever.
func TestConnectTimeout(t *testing.T) {
	queue, err := Connect(t.Context(), Config{Region: "eu-west-1", DefaultHandler: "HandlerJob"})
	if err != nil {
		t.Fatal(err)
	}
	client := queue.client.(*sqs.Client).Options().HTTPClient.(*awshttp.BuildableClient)
	if got := client.GetTimeout(); got != time.Minute {
		t.Errorf("got the HTTP timeout %v, want 1m", got)
	}
}

func TestQueueDoesNotShowSecrets(t *testing.T) {
	queue, err := Connect(t.Context(), Config{
		Key: "key-1", Secret: "secret-1", Token: "token-1", Region: "eu-west-1", DefaultHandler: "HandlerJob",
	})
	if err != nil {
		t.Fatal(err)
	}
	text := fmt.Sprintf("%+v", queue)
	for _, secret := range []string{"key-1", "secret-1", "token-1"} {
		if strings.Contains(text, secret) {
			t.Errorf("the text of the queue shows %s", secret)
		}
	}
}

// This test sends all operations through the real SDK client.
func TestConnectOperations(t *testing.T) {
	setAWSEnvironment(t)
	endpoint, _ := startSQS(t, &fakeSQS{})
	queue, err := Connect(t.Context(), Config{
		Endpoint:       endpoint,
		Prefix:         testPrefix,
		Queue:          "updates",
		DefaultHandler: "HandlerJob",
	})
	if err != nil {
		t.Fatal(err)
	}

	id, err := queue.Dispatch(t.Context(), DispatcherJob{Data: map[string]string{"html": "<b>é</b>"}})
	if err != nil {
		t.Fatal(err)
	}
	job := pop(t, queue, "")
	if job.ID() != id || string(job.data) != `{"html":"<b>é</b>"}` || job.Attempts() != 1 {
		t.Errorf("got message %s with data %s and %d attempts", job.ID(), job.data, job.Attempts())
	}
	if err := job.Release(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	job = pop(t, queue, "")
	if job.Attempts() != 2 {
		t.Errorf("got %d attempts, want 2", job.Attempts())
	}
	if err := job.Delete(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := queue.Dispatch(t.Context(), DispatcherJob{Delay: time.Minute}); err != nil {
		t.Fatal(err)
	}
	if size, err := queue.Clear(t.Context(), ""); err != nil || size != 1 {
		t.Errorf("got size %d and error %v, want 1", size, err)
	}
	if size, err := queue.Size(t.Context(), ""); err != nil || size != 0 {
		t.Errorf("got size %d and error %v, want 0", size, err)
	}
}
