# Move from laravel-plain-sqs to Laravel Go

This package is a port of [dusterio/laravel-plain-sqs](https://github.com/dusterio/laravel-plain-sqs) 0.1.28 on Laravel 12. PHP and Go applications can send to the same queues and receive from the same queues at the same time.

## What stays the same

- The JSON of default messages and plain messages. Go does not escape `/` and letters such as `é`, so the text can be different, but the JSON value is the same.
- The queue URLs, and the handler for each queue name.
- The data that a failed job gets when you send it again.
- The defaults of the worker: 1 try, no backoff, a timeout of 60 seconds and a sleep of 3 seconds. The first queue has the highest priority. After a stop signal, the worker completes the jobs in progress.

## Config

| `config/queue.php` | Go |
|---|---|
| name of the connection | the name in `app.QueueConnection` |
| `default` | Do not use this connection as the default connection. Laravel Go also sends mail, notifications and broadcasts to it, and the driver returns an error for them. |
| `queue` | `Queue` in `queue.Connection`. If you use `driver.Dispatch`, set also `Config.Queue`. |
| `key`, `secret` | `Config.Key`, `Config.Secret` |
| `token` | `Config.Token`, for temporary credentials; the PHP package does not support it |
| `region` | `Config.Region` |
| `endpoint` | `Config.Endpoint` |
| `prefix` | `Config.Prefix` |
| `suffix`, `after_commit` | no field; the PHP package ignores them too |

| `config/sqs-plain.php` | Go |
|---|---|
| `handlers` | `Config.Handlers` |
| `default-handler` | `Config.DefaultHandler` |

You can keep the PHP class names. Return the same name from `JobName`, for example `` `App\Jobs\HandlerJob` ``. `driver.Dispatch` puts `DefaultHandler` in each default message, as PHP does.

| `queue:work` in PHP | Laravel Go |
|---|---|
| `--queue`, `--sleep`, `--max-jobs`, `--max-time`, `--stop-when-empty` | the same |
| `--tries`, `--backoff`, `--timeout` | `Tries`, `Backoff` and `Timeout` in the method `JobOptions` of each job |
| `--once` | `--max-jobs=1 --stop-when-empty` |
| `numprocs` in Supervisor | `--concurrency`, or more processes |

## Calls

| PHP | Go |
|---|---|
| `handle($job, $data)` | `Handle(ctx) error`; the fields of the job are the data |
| `failed($data, $e)` | `Failed(ctx, err) error` |
| `$job->release(10)` | `return queue.Release(10*time.Second)` |
| `$job->delete()` | `return queue.Delete()` |
| `$job->fail($e)` | `return queue.Fail(err)` |
| `$job->attempts()` | `queue.AttemptOf(ctx).Number()` |
| `$job->getJobId()` | `queue.AttemptOf(ctx).ID()` |
| `$job->getQueue()` | `queue.AttemptOf(ctx).Queue()`; it is the name that the worker uses, not the URL |
| `dispatch((new DispatcherJob($data))->setPlain())` | `queue.OnConnection("sqs-plain").Dispatch(ctx, job)` |
| `->onQueue('music')`, `->delay(60)`, `->onGroup('artist-7')` | `.OnQueue("music")`, `.Delay(time.Minute)`, `.OnGroup("artist-7")` |
| `->withDeduplicator(...)` | `.DeduplicationID("...")` |
| `dispatch(new DispatcherJob($data))` | `driver.Dispatch(ctx, plainsqs.DispatcherJob{Data: data})` |
| `Queue::pushRaw($json, 'music')` | `driver.Push(ctx, "music", json, 0)` |
| `Queue::size('music')` | `driver.Sizes(ctx, "music")`, then `Total()` |

## What is different

| | PHP | Go | What you must do |
|---|---|---|---|
| 1 | If a handler calls `release()` and returns, the package deletes the message ([#64](https://github.com/dusterio/laravel-plain-sqs/issues/64)). | The message stays in the queue and comes back after the delay. | Find the handlers that call `release()`. Set `Tries` to 2 or more, or set `RetryFor`, in their jobs. |
| 2 | The handler gets `null` for a message that is `null` or is not valid JSON ([#18](https://github.com/dusterio/laravel-plain-sqs/issues/18)). If an object in the data has the same key two times, PHP uses the last value. | The job fails immediately, and `failed_jobs` keeps the message. `queue:retry` cannot send it again. | Nothing. |
| 3 | The handler gets an array, and PHP can use the text `"259"` as a number. | The types of the message and of the job must be the same. If they are not, the job fails immediately. | Look at real messages before you write a job. Write a `json` tag for each field. |
| 4 | If the handler class does not exist, each try fails. | If the job is not in `Jobs`, it fails immediately, and `failed_jobs` keeps it. | Add each job of `Handlers` and `DefaultHandler` to `Jobs`. |
| 5 | The visibility timeout of the queue must be longer than the timeout of the worker. | The driver reserves a message for 60 seconds, and the worker renews this time while the job runs. | Give the worker the permission `sqs:ChangeMessageVisibility`. |
| 6 | At the timeout, the worker process stops. | At the timeout, the context of the job ends. | Use `ctx` in all calls of the job. |
| 7 | The table `failed_jobs` has the columns `uuid` and `exception`. | The table of Laravel Go has the columns `job_id` and `error`. | Make the table with the migration `queue.CreateTables`. If the applications share a database, set `DB_QUEUE_FAILED_TABLE` to a different name in Go. |
| 8 | An empty `key` or `secret` does not work ([#68](https://github.com/dusterio/laravel-plain-sqs/pull/68)). | `Connect` uses the default AWS credential chain. | Nothing. |
| 9 | If the receive call of a queue fails, the worker does not look in the queues after it. | The worker looks in the next queue, and the error goes to the log. | Nothing. |
| 10 | If you send a mail or a different job to this connection, the handler of the queue gets it as data. | The dispatch returns an error. | Add each job that you send to `Handlers`, also if a different application reads the queue. |
| 11 | An AWS SDK from before November 2023 sends requests to the host in `prefix` ([aws-sdk-php #2823](https://github.com/aws/aws-sdk-php/pull/2823)). | The SDK sends requests to the AWS endpoint of the region. | For a VPC endpoint or a local SQS, set `Endpoint`. |
| 12 | If a key of `handlers` is a queue URL, the default handler gets the messages of this queue, and you see no error. | `Connect` and `New` return an error, also for an empty job name. | Use the queue name in `Handlers`. |

These things can look like errors, but they are the same in PHP and Go:

- If a message has the key `data`, the job gets only its value ([#56](https://github.com/dusterio/laravel-plain-sqs/issues/56)). A failed message also has only this value when you send it again.
- If the data also has the key `data`, a failed message loses one more layer when you send it again.
- The README of the PHP package shows `"job":"App\\Jobs\\HandlerJob@handle"` in a message. The code sends the class name without `@handle` ([#31](https://github.com/dusterio/laravel-plain-sqs/issues/31)).

## While PHP and Go share a queue

- **PHP applications that send:** version 0.1.28 of the PHP package cannot send a `DispatcherJob` in Laravel, because a PHP notice becomes an exception ([#77](https://github.com/dusterio/laravel-plain-sqs/issues/77)). Use the patch of [#78](https://github.com/dusterio/laravel-plain-sqs/pull/78) in these applications. `pushRaw` and the PHP worker do not have this problem.
- **Empty data from PHP:** PHP sends an empty array as `[]`, also when your job is a struct. The job then fails. Send `(object) $data` in PHP.
- **Lists from PHP:** after `array_filter`, a PHP list can have missing keys. PHP then sends an object, for example `{"0":1,"2":3}`, and a Go slice cannot read it. Use `array_values` in PHP.
- **Tries:** PHP and Go use the same delivery count of SQS. Use the same number of tries in both.
- **Release:** a PHP worker still deletes a message that its handler releases.
- **Visibility timeout:** the PHP worker still needs this setting of the queue.

## Steps

1. Copy the values of the tables in [Config](#config).
2. Find the PHP handlers that call `release()`, and read difference 1.
3. Write a job for each handler. Copy the tries, the backoff and the timeout of the PHP worker to `JobOptions`.
4. Send one message of each type to a test queue, and look at the result of the job.
5. Start one Go worker next to the PHP workers. Look at the log and at `queue:failed`.
6. Add Go workers and stop the PHP workers.
7. Move the applications that send messages.
8. Remove the PHP package. This has two effects:
   - `queue:retry` in PHP cannot send the rows of this connection. Use `driver.Push(ctx, queueURL, payload, 0)`.
   - The package deletes each job that calls `release()` on all SQS connections of the Laravel application. After you remove it, these jobs come back.

To go back before step 8, stop the Go workers and start the PHP workers. The messages are the same, so you do not have to change data.

## Not in this package

| Laravel | Use this in Go |
|---|---|
| Serialized job classes (`ShouldQueue` jobs that are not a `DispatcherJob`) | Go cannot run them. The job gets the keys `commandName` and `command`. |
| `Queue::push('Class@method', $data)` | `driver.Dispatch(ctx, plainsqs.DispatcherJob{Data: data, Plain: true})` |
| A deduplicator that returns an empty ID, for content-based deduplication | Set the deduplication ID to a hash of the data. |
| `afterCommit()` | `queue.Dispatch` always waits for the commit. `driver.Dispatch` and `driver.Push` do not wait. |
