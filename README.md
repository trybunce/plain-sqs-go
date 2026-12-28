# plain-sqs-go

A Go port of the PHP package [dusterio/laravel-plain-sqs](https://github.com/dusterio/laravel-plain-sqs). It sends and receives plain JSON messages with Amazon SQS.

PHP and Go applications can use the same queues at the same time. The messages and the config values are the same. [MIGRATION.md](MIGRATION.md) has the differences.

## Install

```sh
go get github.com/trybunce/plain-sqs-go
```

You need Go 1.27 or later.

## Send messages

```go
driver, err := plainsqs.Connect(ctx, plainsqs.Config{
	Region:         "eu-west-1",
	Prefix:         "https://sqs.eu-west-1.amazonaws.com/123456789012",
	Queue:          "updates", // the default queue
	DefaultHandler: `App\Jobs\HandlerJob`,
})
if err != nil {
	return err
}
song := map[string]any{"music": "Sail", "time": 259}

// Sends {"job":"App\\Jobs\\HandlerJob","data":{"music":"Sail","time":259}}
if _, err := driver.Dispatch(ctx, plainsqs.DispatcherJob{Data: song}); err != nil {
	return err
}

// Sends {"music":"Sail","time":259}
if _, err := driver.Dispatch(ctx, plainsqs.DispatcherJob{Data: song, Plain: true}); err != nil {
	return err
}
```

`Connect` uses the default AWS credential chain: environment variables, shared files, or an IAM role. For static credentials, set `Key` and `Secret`. If you have an `*sqs.Client`, use `New`, and give the client an HTTP timeout.

`DispatcherJob` also has `Queue`, `Delay`, `MessageGroupID` and `DeduplicationID`.

## Receive messages

`Handlers` maps a queue name to a job name. All other queues use `DefaultHandler`.

`Reserve` gives a message to the worker of [Laravel Go](https://laravel.com/go/docs) as a job. The data of the job is the value of the key `data`. If the message has no such key, or if its value is `null`, the data is the full message.

## Test

```sh
go test -race ./...
```

The tests use an SQS in memory. They do not need AWS or Docker.

## License

[MIT](LICENSE)
