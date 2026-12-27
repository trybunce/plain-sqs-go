package plainsqs

import (
	"context"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// httpTimeout is the HTTP timeout of the Laravel SQS connector.
const httpTimeout = 60 * time.Second

// Connect makes an SQS client from the config and returns a Queue. If you have
// an SQS client, use NewQueue.
func Connect(ctx context.Context, cfg Config) (*Queue, error) {
	var provider aws.CredentialsProvider // nil is the default AWS credential chain
	if cfg.Key != "" && cfg.Secret != "" {
		provider = credentials.NewStaticCredentialsProvider(cfg.Key, cfg.Secret, cfg.Token)
	}
	awsConfig, err := config.LoadDefaultConfig(ctx,
		config.WithRegion(cfg.Region),
		config.WithCredentialsProvider(provider),
		config.WithHTTPClient(awshttp.NewBuildableClient().WithTimeout(httpTimeout)),
	)
	if err != nil {
		return nil, fmt.Errorf("plainsqs: load AWS config: %w", err)
	}
	client := sqs.NewFromConfig(awsConfig, func(options *sqs.Options) {
		if cfg.Endpoint != "" {
			options.BaseEndpoint = &cfg.Endpoint
		}
	})
	return NewQueue(client, cfg)
}
