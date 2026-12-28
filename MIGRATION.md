# Move from laravel-plain-sqs to Go

This package is a port of [dusterio/laravel-plain-sqs](https://github.com/dusterio/laravel-plain-sqs) 0.1.28 on Laravel 12. PHP and Go applications can send to the same queues and receive from the same queues at the same time.

## What stays the same

- The JSON of default messages, plain messages and failed messages. Go does not escape `/` and letters such as `é`, so the text can be different, but the JSON value is the same.
- The queue URLs, and the handler for each queue name.
- The payload of a failed message. `PushRaw` can use the rows that PHP adds to `failed_jobs` for this connection.

## Config

| `config/queue.php` | Go |
|---|---|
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

## Calls

| PHP | Go |
|---|---|
| `dispatch(new DispatcherJob($data))` | `driver.Dispatch(ctx, DispatcherJob{Data: data})` |
| `setPlain()` | `DispatcherJob.Plain` |
| `onQueue('music')` | `DispatcherJob.Queue` |
| `delay(60)` | `DispatcherJob.Delay` |
| `onGroup('artist-7')` | `DispatcherJob.MessageGroupID` |
| `withDeduplicator(...)` | `DispatcherJob.DeduplicationID` |
| `Queue::pushRaw($json, 'music')` | `driver.PushRaw(ctx, json, "music")` |
| `Queue::size('music')` | `driver.Size(ctx, "music")` |
| `queue:clear` | `driver.Clear(ctx, "music")` |
| `$job->release(10)` | `job.Release(ctx, 10*time.Second)` |
| `$job->delete()` | `job.Delete(ctx)` |
| `$job->attempts()` | `job.Attempts()` |
| `$job->getJobId()` | `job.ID()` |
| `$job->getQueue()` | `job.QueueURL()` |
| `$job->getRawBody()` | `job.RawBody()` |

## What is different

| | PHP | Go | What you must do |
|---|---|---|---|
| 1 | If a handler calls `release()` and returns, the package deletes the message ([#64](https://github.com/dusterio/laravel-plain-sqs/issues/64)). | The message stays in the queue and comes back after the delay. | Find the handlers that call `release()`. |
| 2 | The handler gets `null` for a message that is `null` or is not valid JSON ([#18](https://github.com/dusterio/laravel-plain-sqs/issues/18)). `pushRaw` changes text that is not valid JSON to `null`. | `Job.Data` returns `ErrInvalidBody`. `PushRaw` returns an error. | Use `Job.OriginalBody` if you need the text. |
| 3 | An empty `key` or `secret` does not work ([#68](https://github.com/dusterio/laravel-plain-sqs/pull/68)). | `Connect` uses the default AWS credential chain. | Nothing. |
| 4 | An AWS SDK from before November 2023 sends requests to the host in `prefix` ([aws-sdk-php #2823](https://github.com/aws/aws-sdk-php/pull/2823)). | The SDK sends requests to the AWS endpoint of the region. | For a VPC endpoint or a local SQS, set `Endpoint`. |

These things can look like errors, but they are the same in PHP and Go:

- If a message has the key `data`, the handler gets only its value ([#56](https://github.com/dusterio/laravel-plain-sqs/issues/56)). A failed message also has only this value when you send it again. In Go, `job.OriginalBody()` has the full message.
- If the data also has the key `data`, a failed message loses one more layer when you send it again.
- The README of the PHP package shows `"job":"App\\Jobs\\HandlerJob@handle"` in a message. The code sends the class name without `@handle` ([#31](https://github.com/dusterio/laravel-plain-sqs/issues/31)).

## While PHP and Go share a queue

- **PHP applications that send:** version 0.1.28 of the PHP package cannot send a `DispatcherJob` in Laravel, because a PHP notice becomes an exception ([#77](https://github.com/dusterio/laravel-plain-sqs/issues/77)). Use the patch of [#78](https://github.com/dusterio/laravel-plain-sqs/pull/78) in these applications. `pushRaw` and the PHP worker do not have this problem.
- **Empty data from PHP:** PHP sends an empty array as `[]`, also when your handler expects an object. A Go handler that decodes a struct or a map must accept `[]`.
- **Lists from PHP:** after `array_filter`, a PHP list can have missing keys. PHP then sends an object, for example `{"0":1,"2":3}`, and a Go handler cannot decode it as a slice. Use `array_values` in PHP.
- **Empty data from Go:** a nil slice or map is `null` in JSON, and the handler then gets the full message. Send an empty slice or map.
- **Release:** a PHP worker still deletes a message that its handler releases.

## Not in this package

| Laravel | Use this in Go |
|---|---|
| Serialized job classes (`ShouldQueue` jobs that are not a `DispatcherJob`) | Go cannot run them. The handler gets the keys `commandName` and `command`. |
| `Queue::push('Class@method', $data)` | `DispatcherJob{Data: data, Plain: true}`. For a FIFO queue, also set `MessageGroupID`. PHP uses the queue name. |
| A deduplicator that returns an empty ID, for content-based deduplication | Set `DeduplicationID` to a hash of the data. |
| `Queue::bulk()` | Call `Dispatch` in a loop. |
| `afterCommit()` | Call `Dispatch` after the commit. |
| `Queue::pendingSize()`, `delayedSize()`, `reservedSize()` | Get the queue attributes with the AWS SDK. |
