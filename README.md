# plain-sqs-go

A queue driver for [Laravel Go](https://laravel.com/go/docs) that reads and sends plain JSON messages with Amazon SQS. It is a Go port of the PHP package [dusterio/laravel-plain-sqs](https://github.com/dusterio/laravel-plain-sqs).

Use it for a queue that you share with other applications. A message such as `{"music":"Sail","time":259}` runs a job of your application, and your jobs go out as plain JSON. The `sqs` driver of Laravel Go cannot do this, because it adds its own data to each message.

The commands of Laravel Go, for example `queue:work`, `queue:failed` and `queue:retry`, work as usual.

PHP and Go applications can use the same queues at the same time. [MIGRATION.md](MIGRATION.md) has the steps to move from PHP and the differences.

## Install

```sh
go get github.com/trybunce/plain-sqs-go
```

You need Go 1.27 or later. The tests use Laravel Go 0.7.0.

## Connect

Add the connection in the function `Register` of your `laravel.Options`:

```go
func register(app *laravel.Registrar) error {
	driver, err := plainsqs.Connect(context.Background(), plainsqs.Config{
		Region:         "eu-west-1",
		Prefix:         "https://sqs.eu-west-1.amazonaws.com/123456789012",
		Handlers:       map[string]string{"music": "MusicJob"},
		DefaultHandler: "UpdateJob",
	})
	if err != nil {
		return err
	}
	app.QueueConnection("sqs-plain", queue.Connection{Driver: driver, Queue: "updates"})
	return nil
}
```

- `Handlers` maps a queue name to a job name. A queue URL and an empty job name give an error. All other queues use `DefaultHandler`.
- `Connect` uses the default AWS credential chain: environment variables, shared files, or an IAM role. For static credentials, set `Key` and `Secret`. If you have an `*sqs.Client`, use `New`, and give the client an HTTP timeout of 30 seconds.

## Receive messages

A job has the fields of the message. `JobName` returns the name that is in `Handlers`.

```go
type MusicJob struct {
	Music string `json:"music"`
	Time  int    `json:"time"`
}

func (MusicJob) JobName() string { return "MusicJob" }

func (MusicJob) JobOptions() queue.Options {
	return queue.Options{Tries: 3, Backoff: []time.Duration{10 * time.Second, time.Minute}}
}

func (j MusicJob) Handle(ctx context.Context) error {
	return play(ctx, j.Music)
}
```

Add the job to `Jobs` in your `laravel.Options`, and start a worker:

```sh
go run . queue:work sqs-plain --queue=music,updates --concurrency=8
```

- The job gets the value of the key `data`. If the message has no such key, or if its value is `null`, the job gets the full message.
- Write a `json` tag for each field, because the letter case of the keys must be the same.
- If the data is not an object, or if it can have different forms, give the job the methods `MarshalJSON` and `UnmarshalJSON`.
- Each delivery is one try, also after `queue.Release` and after a crash of the worker. The default is 1 try: after a crash during a job, the job fails at the next delivery and does not run again. Set `Tries` to 2 or more, or set `RetryFor`, for each job that uses `queue.Release` or that can run two times.
- `RetryFor` counts from the first delivery, not from the time when the message went into the queue.
- SQS can deliver a message more than one time. The job must accept a message that it already handled.
- When a job fails for the last time, Laravel Go deletes the message from SQS, and only the table `failed_jobs` keeps it. The migration `queue.CreateTables` makes this table. Without a database and this table, the message is lost.
- If Laravel Go cannot read a message, the job fails immediately.
- If you change the job of a queue in `Handlers`, `queue:retry` returns an error for the older failed jobs of this queue. First change the value of `job` in their column `payload`.

## Send messages

```go
// Sends {"music":"Sail","time":259}
_, err := queue.OnConnection("sqs-plain").OnQueue("music").Dispatch(ctx, MusicJob{Music: "Sail", Time: 259})
```

The message has only the data of the job. This has some effects:

- The receiver runs the job of the queue. If you send a different job to the queue, you get an error. If a different application reads the queue, add your job to `Handlers` too.
- Do not set `QUEUE_CONNECTION` to this connection. Laravel Go sends mail, notifications and broadcasts to the default connection, and they would get this error.
- The receiver uses the SQS message ID as the job ID.
- A chain, a batch, a unique job, a debounced job and a job with the data `null` return an error, because the receiver could not complete them. The log context, the trace and the language of the sender are not in the message.
- The maximum delay is 15 minutes. A FIFO queue does not accept a delay.
- If your job has a field with the key `data`, the receiver gets only the value of this field.

`driver.Dispatch` sends the default format of the PHP package, and returns the SQS message ID. Keep the `driver` of the function `register` in a package variable to use it in other functions.

```go
song := map[string]any{"music": "Sail", "time": 259}

// Sends {"job":"UpdateJob","data":{"music":"Sail","time":259}}
_, err := driver.Dispatch(ctx, plainsqs.DispatcherJob{Data: song, Queue: "music"})
```

## Queue settings

- **Visibility timeout:** the driver does not use this setting. It reserves a message for 60 seconds, and the worker renews this time while the job runs.
- **Receive message wait time:** if a worker has more than one queue, keep it at 0, or use one worker for each queue. If it is 20 seconds, the worker waits 20 seconds at an empty queue before it looks in the next queue. After a stop signal, the worker also completes this wait before it stops.
- **Dead-letter queue:** set its maximum receive count higher than `Tries`. If it is not higher, SQS can move a message before the job fails.
- **Permissions:** the worker needs `sqs:ReceiveMessage`, `sqs:DeleteMessage` and `sqs:ChangeMessageVisibility`. To send, you need `sqs:SendMessage`. The command `queue:clear` needs `sqs:GetQueueAttributes` and `sqs:PurgeQueue`.

A worker gets one message with each request. For more messages in each second, start more workers.

## New versions of Laravel Go

Laravel Go is a beta version, and the format of its queued jobs is internal. If a new version has a different format, `Connect` and `New` return an error, and your application does not start. The messages stay in SQS.

## Test

```sh
go test -race ./...
```

The tests use the worker of Laravel Go and an SQS in memory. They do not need AWS or Docker.

## License

[MIT](LICENSE)
