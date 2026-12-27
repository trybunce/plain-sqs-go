# Move from laravel-plain-sqs to Go

This package is a port of [dusterio/laravel-plain-sqs](https://github.com/dusterio/laravel-plain-sqs) 0.1.28 on Laravel 12. PHP and Go applications can send to the same queues and receive from the same queues at the same time.

## What stays the same

- The JSON of default messages, plain messages and failed messages. Go does not escape `/` and letters such as `é`, so the text can be different, but the JSON value is the same.
- The queue URLs, and the handler for each queue name.
- The worker: 1 try, no backoff, a timeout of 60 seconds and a sleep of 3 seconds. The first queue has the highest priority. After a stop signal, the worker completes the message in progress.
- The rows in `failed_jobs`. `queue:retry` can use the rows that Go adds, and `PushRaw` can use the rows that PHP adds for this connection.

## Config

| `config/queue.php` | Go |
|---|---|
| name of the connection | `Config.Connection`, the default is `sqs-plain`; `queue:retry` uses this name |
| `key`, `secret` | `Config.Key`, `Config.Secret` |
| `token` | `Config.Token`, for temporary credentials; the PHP package does not support it |
| `region` | `Config.Region` |
| `endpoint` | `Config.Endpoint` |
| `prefix` | `Config.Prefix` |
| `queue` | `Config.Queue` |
| `suffix`, `after_commit` | no field; the PHP package ignores them too |

| `config/sqs-plain.php` | Go |
|---|---|
| `handlers` | `Config.Handlers` |
| `default-handler` | `Config.DefaultHandler` |

`Dispatch` puts `DefaultHandler` in each default message, as PHP does. Keep the full class name, for example `` `App\Jobs\HandlerJob` ``, if other applications read it.

| `queue:work` | Go |
|---|---|
| `--queue=music,updates` | `Worker.Queues` |
| `--tries` | `Worker.Tries` |
| `--backoff=10,60` | `Worker.Backoff` |
| `--timeout` | `Worker.Timeout` |
| `--sleep` | `Worker.Sleep` |
| `--once` | `Worker.ProcessNext`. PHP has no timeout here: set `Timeout` to 0 for the same result. `ProcessNext` does not sleep if it finds no message. |
| `numprocs` in Supervisor | the number of goroutines that call `Worker.Run` |

## Calls

| PHP | Go |
|---|---|
| `dispatch(new DispatcherJob($data))` | `queue.Dispatch(ctx, DispatcherJob{Data: data})` |
| `setPlain()` | `DispatcherJob.Plain` |
| `onQueue('music')` | `DispatcherJob.Queue` |
| `delay(60)` | `DispatcherJob.Delay` |
| `onGroup('artist-7')` | `DispatcherJob.MessageGroupID` |
| `withDeduplicator(...)` | `DispatcherJob.DeduplicationID` |
| `Queue::pushRaw($json, 'music')` | `queue.PushRaw(ctx, json, "music")` |
| `Queue::size('music')` | `queue.Size(ctx, "music")` |
| `queue:clear` | `queue.Clear(ctx, "music")` |
| `handle($job, $data)` | `Handle(ctx, job, data)` |
| `failed($data, $e, $uuid, $job)` | `Failed(ctx, job, data, err)` |
| `$job->release(10)` | `job.Release(ctx, 10*time.Second)` |
| `$job->delete()` | `job.Delete(ctx)` |
| `$job->fail($e)` | `job.Fail(err)` |
| `$job->attempts()` | `job.Attempts()` |
| `$job->getJobId()` | `job.ID()` |
| `$job->getQueue()` | `job.QueueURL()` |
| `$job->getRawBody()` | `job.RawBody()` |

## What is different

| | PHP | Go | What you must do |
|---|---|---|---|
| 1 | If a handler calls `release()` and returns, the package deletes the message ([#64](https://github.com/dusterio/laravel-plain-sqs/issues/64)). | The message stays in the queue and comes back after the delay. | Find the handlers that call `release()`. Set `Tries` to 2 or more for them. |
| 2 | The worker deletes a failed message, calls `failed()`, and then writes to `failed_jobs`. | The worker calls `OnFailed`, `Failed`, and then deletes the message. If `OnFailed` returns an error, the message comes back after the visibility timeout. | Write `OnFailed`. It must accept a row that is already there. |
| 3 | The handler gets `null` for a message that is `null` or is not valid JSON ([#18](https://github.com/dusterio/laravel-plain-sqs/issues/18)). `pushRaw` changes text that is not valid JSON to `null`. | The try fails with `ErrInvalidBody`, and the handler does not run. `PushRaw` returns an error. | Save `FailedJob.OriginalBody` if you need the text. |
| 4 | At the timeout, the worker process stops. | At the timeout, the context of the handler ends. | Use `ctx` in all calls of the handler. |
| 5 | Each message fails if the handler class does not exist. | `Run` returns an error at the start. | Register a handler for each queue of the worker. |
| 6 | An empty `key` or `secret` does not work ([#68](https://github.com/dusterio/laravel-plain-sqs/pull/68)). | `Connect` uses the default AWS credential chain. | Nothing. |
| 7 | Each message gets a new handler object. | All messages use the same handler value. | Do not keep the data of a message in the handler. |
| 8 | An AWS SDK from before November 2023 sends requests to the host in `prefix` ([aws-sdk-php #2823](https://github.com/aws/aws-sdk-php/pull/2823)). | The SDK sends requests to the AWS endpoint of the region. | For a VPC endpoint or a local SQS, set `Endpoint`. |
| 9 | If the receive call of a queue fails, the worker does not look in the queues after it. | The worker writes the error to the log and looks in the next queue. | Nothing. |

These things can look like errors, but they are the same in PHP and Go:

- If a message has the key `data`, the handler gets only its value ([#56](https://github.com/dusterio/laravel-plain-sqs/issues/56)). A failed message also has only this value when you send it again. In Go, `job.OriginalBody()` and `FailedJob.OriginalBody` have the full message.
- If the data also has the key `data`, a failed message loses one more layer when you send it again.
- The README of the PHP package shows `"job":"App\\Jobs\\HandlerJob@handle"` in a message. The code sends the class name without `@handle` ([#31](https://github.com/dusterio/laravel-plain-sqs/issues/31)).
- With `Tries` 0 there is no limit. If a message always fails and there is no `Backoff`, the worker tries it again immediately, and the queues after it wait. Set a limit, or set a backoff and a dead-letter queue.

## While PHP and Go share a queue

- **PHP applications that send:** version 0.1.28 of the PHP package cannot send a `DispatcherJob` in Laravel, because a PHP notice becomes an exception ([#77](https://github.com/dusterio/laravel-plain-sqs/issues/77)). Use the patch of [#78](https://github.com/dusterio/laravel-plain-sqs/pull/78) in these applications. `pushRaw` and the PHP worker do not have this problem.
- **Empty data from PHP:** PHP sends an empty array as `[]`, also when your handler expects an object. A Go handler that decodes a struct or a map must accept `[]`.
- **Lists from PHP:** after `array_filter`, a PHP list can have missing keys. PHP then sends an object, for example `{"0":1,"2":3}`, and a Go handler cannot decode it as a slice. Use `array_values` in PHP.
- **Empty data from Go:** a nil slice or map is `null` in JSON, and the handler then gets the full message. Send an empty slice or map.
- **Tries:** PHP and Go use the same delivery count of SQS. Use the same number of tries in both.
- **Release:** a PHP worker still deletes a message that its handler releases.

## Steps

1. Copy the values of the tables in [Config](#config).
2. Find the PHP handlers that call `release()`, and read difference 1.
3. Make sure that the visibility timeout of each queue is longer than `Timeout`.
4. Send one message of each type to a test queue, and look at the result of the Go handler.
5. Start one Go worker next to the PHP workers. Look at the log and at `failed_jobs`.
6. Add Go workers and stop the PHP workers.
7. Move the applications that send messages.
8. Remove the PHP package. This has two effects:
   - `queue:retry` cannot send the rows of this connection. Use `PushRaw`.
   - The package deletes each job that calls `release()` on all SQS connections of the Laravel application. After you remove it, these jobs come back.

To go back before step 8, stop the Go workers and start the PHP workers. The messages are the same, so you do not have to change data.

## Not in this package

| Laravel | Use this in Go |
|---|---|
| Serialized job classes (`ShouldQueue` jobs that are not a `DispatcherJob`) | Go cannot run them. The handler gets the keys `commandName` and `command`. |
| `Queue::push('Class@method', $data)` | `DispatcherJob{Data: data, Plain: true}`. The worker uses the handler of the queue, as in PHP. For a FIFO queue, also set `MessageGroupID`. PHP uses the queue name. |
| A deduplicator that returns an empty ID, for content-based deduplication | Set `DeduplicationID` to a hash of the data. |
| `Queue::bulk()` | Call `Dispatch` in a loop. |
| `afterCommit()` | Call `Dispatch` after the commit. |
| `Queue::pendingSize()`, `delayedSize()`, `reservedSize()` | Get the queue attributes with the AWS SDK. |
| `--stop-when-empty` | Call `ProcessNext` until `found` is false. |
| `--memory`, `--max-jobs`, `--max-time`, `--rest`, `queue:restart`, `queue:pause`, maintenance mode | Your process manager. |
| Queue events such as `JobProcessed` and `JobFailed` | `OnFailed`, `Logger`, or a `Handler` that calls your handler. If your handler has the method `Failed`, the outer handler needs it too. |
