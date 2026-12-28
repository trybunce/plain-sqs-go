package plainsqs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/smithy-go"
	"go.laravel.com/queue"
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
	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	out, err := call(r.Context(), &in)
	if api, ok := errors.AsType[smithy.APIError](err); ok {
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]string{"__type": "com.amazonaws.sqs#" + api.ErrorCode(), "message": api.ErrorMessage()})
		return
	}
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

			driver, err := Connect(t.Context(), test.cfg)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := driver.Dispatch(t.Context(), DispatcherJob{Queue: "music"}); err != nil {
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

// SQS waits up to 20 seconds for a message, so a shorter timeout ends this wait. If
// a renew request gets no answer, a second one needs time before the reservation
// ends.
func TestConnectTimeout(t *testing.T) {
	driver, err := Connect(t.Context(), Config{Region: "eu-west-1", DefaultHandler: "HandlerJob"})
	if err != nil {
		t.Fatal(err)
	}
	client := driver.client.(*sqs.Client).Options().HTTPClient.(*awshttp.BuildableClient)
	got, longest := client.GetTimeout(), queue.Lease-queue.Heartbeat-10*time.Second
	if got <= 20*time.Second || got > longest {
		t.Errorf("got the HTTP timeout %s, want more than 20s and at most %s", got, longest)
	}
}

func TestDriverDoesNotShowSecrets(t *testing.T) {
	driver, err := Connect(t.Context(), Config{
		Key: "key-1", Secret: "secret-1", Token: "token-1", Region: "eu-west-1", DefaultHandler: "HandlerJob",
	})
	if err != nil {
		t.Fatal(err)
	}
	text := fmt.Sprintf("%+v", driver)
	for _, secret := range []string{"key-1", "secret-1", "token-1"} {
		if strings.Contains(text, secret) {
			t.Errorf("the text of the driver shows %s", secret)
		}
	}
}

// This test sends all operations through the real SDK client.
func TestConnectOperations(t *testing.T) {
	setAWSEnvironment(t)
	endpoint, _ := startSQS(t, &fakeSQS{})
	driver, err := Connect(t.Context(), Config{
		Endpoint:       endpoint,
		Prefix:         testPrefix,
		Queue:          "updates",
		DefaultHandler: "HandlerJob",
	})
	if err != nil {
		t.Fatal(err)
	}

	id, err := driver.Dispatch(t.Context(), DispatcherJob{Data: map[string]string{"html": "<b>é</b>"}})
	if err != nil {
		t.Fatal(err)
	}
	job := reserve(t, driver, "updates")
	payload := fields(job.Payload())
	if string(payload["id"]) != `"`+id+`"` || string(payload["data"]) != `{"html":"<b>é</b>"}` || job.Attempts() != 1 {
		t.Errorf("got the payload %s and %d attempts", job.Payload(), job.Attempts())
	}
	if held, err := job.Release(t.Context(), 0); !held || err != nil {
		t.Errorf("Release: got %t and %v, want true", held, err)
	}
	if held, err := job.Renew(t.Context()); held || err != nil {
		t.Errorf("Renew after Release: got %t and %v, want false", held, err)
	}
	job = reserve(t, driver, "updates")
	if job.Attempts() != 2 {
		t.Errorf("got %d attempts, want 2", job.Attempts())
	}
	if held, err := job.Renew(t.Context()); !held || err != nil {
		t.Errorf("Renew: got %t and %v, want true", held, err)
	}
	if held, err := job.Delete(t.Context()); !held || err != nil {
		t.Errorf("Delete: got %t and %v, want true", held, err)
	}
	if _, err := driver.Dispatch(t.Context(), DispatcherJob{Delay: time.Minute}); err != nil {
		t.Fatal(err)
	}
	if count, err := driver.Clear(t.Context(), ""); err != nil || count != 1 {
		t.Errorf("got %d messages and error %v, want 1", count, err)
	}
	if sizes, err := driver.Sizes(t.Context(), ""); err != nil || sizes.Total() != 0 {
		t.Errorf("got %+v and error %v, want an empty queue", sizes, err)
	}
}
