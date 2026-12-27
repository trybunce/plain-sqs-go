# plain-sqs-go

A Go port of the PHP package [dusterio/laravel-plain-sqs](https://github.com/dusterio/laravel-plain-sqs). It sends and receives plain JSON messages with Amazon SQS.

PHP and Go applications can use the same queues at the same time. The messages, the config values and the worker rules are the same. [MIGRATION.md](MIGRATION.md) has the steps to move from PHP and the differences.

## Install

```sh
go get github.com/trybunce/plain-sqs-go
```

You need Go 1.25 or later.

## Send messages

```go
queue, err := plainsqs.Connect(ctx, plainsqs.Config{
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
if _, err := queue.Dispatch(ctx, plainsqs.DispatcherJob{Data: song}); err != nil {
	return err
}

// Sends {"music":"Sail","time":259}
if _, err := queue.Dispatch(ctx, plainsqs.DispatcherJob{Data: song, Plain: true}); err != nil {
	return err
}
```

`Connect` uses the default AWS credential chain: environment variables, shared files, or an IAM role. For static credentials, set `Key` and `Secret`. If you have an `*sqs.Client`, use `NewQueue`, and give the client an HTTP timeout.

`DispatcherJob` also has `Queue`, `Delay`, `MessageGroupID` and `DeduplicationID`.

## Receive messages

`Handlers` maps a queue name to a handler name. All other queues use `DefaultHandler`.

```go
ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM, syscall.SIGQUIT)
defer stop()

queue, err := plainsqs.Connect(ctx, plainsqs.Config{
	Region:         "eu-west-1",
	Prefix:         "https://sqs.eu-west-1.amazonaws.com/123456789012",
	Queue:          "updates",
	Handlers:       map[string]string{"music": "MusicJob"},
	DefaultHandler: `App\Jobs\HandlerJob`,
})
if err != nil {
	return err
}

worker := plainsqs.NewWorker(queue)
worker.Queues = []string{"music", "updates"} // music has the highest priority
worker.Tries = 3
worker.Backoff = []time.Duration{10 * time.Second, time.Minute}
worker.OnFailed = saveFailedJob
worker.Register("MusicJob", plainsqs.HandlerFunc(handleMusic))
worker.Register(`App\Jobs\HandlerJob`, plainsqs.HandlerFunc(handleUpdate))

return worker.Run(ctx)
```

A handler gets the value of the key `data`. If the message has no such key, or if its value is `null`, the handler gets the full message.

```go
func handleMusic(ctx context.Context, job *plainsqs.Job, data json.RawMessage) error {
	var song struct {
		Music string `json:"music"`
		Time  int    `json:"time"`
	}
	if err := json.Unmarshal(data, &song); err != nil {
		job.Fail(err) // a new try cannot help
		return nil
	}
	return play(ctx, song.Music)
}
```

- Use `ctx` in all calls of the handler. It ends at `Timeout`, and the worker cannot stop a handler that ignores it.
- SQS can deliver a message more than one time. The handler must accept a message that it already handled.

### What the worker does with a message

| The handler | Before the last try | At the last try |
|---|---|---|
| returns nil | delete | delete |
| returns an error, or panics | release with `Backoff` | fail |
| calls `job.Release` and returns nil | keep; SQS delivers the message after the delay | the same |
| calls `job.Fail` | fail | fail |
| returns an error after `Timeout` | keep; SQS delivers the message after the visibility timeout | fail |

*Fail* means that the worker calls `OnFailed`, then the optional method `Failed` of the handler, and then deletes the message. If `OnFailed` returns an error, the message stays in SQS, and the worker tries again after the visibility timeout.

Each delivery is one try, also after `job.Release`. The default is 1 try, as in Laravel. If a handler calls `job.Release`, set `Tries` to 2 or more. If it is 1, the next delivery goes to `OnFailed`, and the handler does not get it.

### Keep the failed messages

`OnFailed` is necessary, because the worker then deletes the message. This function adds a row to the table `failed_jobs` of Laravel in MySQL. The Laravel command `queue:retry` can use the row.

```go
func saveFailedJob(ctx context.Context, job plainsqs.FailedJob) error {
	_, err := db.ExecContext(ctx, `
		INSERT INTO failed_jobs (uuid, connection, queue, payload, exception, failed_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON DUPLICATE KEY UPDATE failed_at = failed_at`,
		job.UUID, job.Connection, job.Queue, string(job.Payload), job.Exception.Error(), job.FailedAt)
	return err
}
```

- `OnFailed` can get the same message two times, for example if the delete call fails. The column `uuid` is unique, so the statement must accept a row that is already there. In PostgreSQL, use `ON CONFLICT (uuid) DO NOTHING`.
- Use `ctx` here too. It ends after `Timeout`, so a database that does not answer cannot stop the worker.
- If the message is not valid JSON, `Payload` has the data `null`, and only `OriginalBody` has the text. The table has no column for it. Save it if you need it, and do not send this row again.
- In Go, `queue.PushRaw(ctx, payload, queueURL)` sends a failed message again. `PushRaw` and `queue:retry` have no message group ID, so they do not work for a FIFO queue. Use `Dispatch` with `Plain` and `MessageGroupID`.

### More messages at the same time

One `Run` handles one message at a time, as one PHP worker does. For more, call `Run` in more goroutines. The handlers and `OnFailed` must then be safe for concurrent use.

```go
var group sync.WaitGroup
for range 8 {
	group.Go(func() {
		if err := worker.Run(ctx); err != nil {
			log.Fatal(err) // a mistake in the setup
		}
	})
}
group.Wait()
```

### Stop the worker

When `ctx` ends, `Run` completes the message in progress and returns. The context of the handler does not end at this time. Give the process more time than `Timeout` before a forced stop, for example with `terminationGracePeriodSeconds` in Kubernetes.

### Queue settings

The package does not change the settings of your queues.

- **Visibility timeout:** set it longer than `Timeout`. If it is shorter, SQS delivers a message again while the handler runs. The SQS default is 30 seconds and the `Timeout` default is 60 seconds, so change one of them.
- **Receive message wait time:** if a worker has more than one queue, keep it at 0, or use one worker for each queue. If it is 20 seconds, the worker waits 20 seconds at an empty queue before it looks in the next queue.
- **Dead-letter queue:** set its maximum receive count higher than `Tries`. If it is not higher, SQS can move a message before `OnFailed` gets it.

## Test

```sh
go test -race ./...
```

The tests use an SQS in memory. They do not need AWS or Docker.

## License

[MIT](LICENSE)
