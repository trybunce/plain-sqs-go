package plainsqs

import (
	"errors"
	"fmt"
	"strings"
)

// Config has the values of the sqs-plain connection in config/queue.php and of
// config/sqs-plain.php.
type Config struct {
	// Key and Secret are static AWS credentials, and Token is an optional session
	// token. If Key or Secret is empty, Connect uses the default AWS credential
	// chain. New ignores these three values, Region and Endpoint.
	Key, Secret, Token string

	// Region is the AWS region. The default comes from the AWS environment.
	Region string

	// Endpoint replaces the AWS endpoint, for example for a VPC endpoint. The SDK
	// does not send requests to the host in Prefix.
	Endpoint string

	// Prefix is the queue URL without the queue name, for example
	// https://sqs.eu-west-1.amazonaws.com/123456789012.
	Prefix string

	// Queue is the default queue of Dispatch: a name or a full URL. Laravel Go does
	// not use it. Its default queue is in queue.Connection.
	Queue string

	// Handlers maps a queue name to a job name. The method JobName of the job
	// returns this name. A queue URL gives an error.
	Handlers map[string]string

	// DefaultHandler is the job name for a queue that is not in Handlers.
	DefaultHandler string
}

// queueURL returns the URL of a queue. The queue is a name, a full URL, or ""
// for the default queue.
func (c Config) queueURL(queue string) (string, error) {
	if queue == "" {
		queue = c.Queue
	}
	if queue == "" {
		return "", errors.New("plainsqs: no queue: set Config.Queue or give a queue name")
	}
	if strings.Contains(queue, "://") {
		return queue, nil
	}
	if c.Prefix == "" {
		return "", fmt.Errorf("plainsqs: queue %q is not a URL, and Config.Prefix is empty", queue)
	}
	return strings.TrimRight(c.Prefix, "/") + "/" + queue, nil
}

// handlerName returns the job name for a queue URL.
func (c Config) handlerName(url string) string {
	if handler, ok := c.Handlers[queueName(url)]; ok {
		return handler
	}
	return c.DefaultHandler
}

func queueName(url string) string { return url[strings.LastIndex(url, "/")+1:] }

func isFIFO(url string) bool { return strings.HasSuffix(url, ".fifo") }
