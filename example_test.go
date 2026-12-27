package plainsqs_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"os/signal"
	"syscall"
	"time"

	plainsqs "github.com/trybunce/plain-sqs-go"
)

var config = plainsqs.Config{
	Region:         "eu-west-1",
	Prefix:         "https://sqs.eu-west-1.amazonaws.com/123456789012",
	Queue:          "updates",
	Handlers:       map[string]string{"music": "MusicJob"},
	DefaultHandler: `App\Jobs\HandlerJob`,
}

var db *sql.DB // the database with the table failed_jobs

func ExampleQueue_Dispatch() {
	ctx := context.Background()
	queue, err := plainsqs.Connect(ctx, config)
	if err != nil {
		log.Fatal(err)
	}
	song := map[string]any{"music": "Sail", "time": 259}

	// {"job":"App\\Jobs\\HandlerJob","data":{"music":"Sail","time":259}}
	if _, err := queue.Dispatch(ctx, plainsqs.DispatcherJob{Data: song}); err != nil {
		log.Fatal(err)
	}

	// {"music":"Sail","time":259}
	if _, err := queue.Dispatch(ctx, plainsqs.DispatcherJob{Data: song, Plain: true}); err != nil {
		log.Fatal(err)
	}

	// A different queue and a delay.
	if _, err := queue.Dispatch(ctx, plainsqs.DispatcherJob{Data: song, Queue: "music", Delay: time.Minute}); err != nil {
		log.Fatal(err)
	}

	// A FIFO queue.
	if _, err := queue.Dispatch(ctx, plainsqs.DispatcherJob{Data: song, Queue: "music.fifo", MessageGroupID: "artist-7"}); err != nil {
		log.Fatal(err)
	}
}

func ExampleWorker_Run() {
	// A signal ends ctx. Run then completes the message in progress and returns.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM, syscall.SIGQUIT)
	defer stop()

	queue, err := plainsqs.Connect(ctx, config)
	if err != nil {
		log.Fatal(err)
	}

	worker := plainsqs.NewWorker(queue)
	worker.Queues = []string{"music", "updates"} // music has the highest priority
	worker.Tries = 3
	worker.Backoff = []time.Duration{10 * time.Second, time.Minute}
	worker.OnFailed = saveFailedJob

	worker.Register("MusicJob", plainsqs.HandlerFunc(handleMusic))
	worker.Register(`App\Jobs\HandlerJob`, plainsqs.HandlerFunc(
		func(ctx context.Context, job *plainsqs.Job, data json.RawMessage) error {
			fmt.Printf("message %s, attempt %d: %s\n", job.ID(), job.Attempts(), data)
			return nil
		},
	))

	if err := worker.Run(ctx); err != nil {
		log.Fatal(err)
	}
}

func handleMusic(ctx context.Context, job *plainsqs.Job, data json.RawMessage) error {
	var song struct {
		Music string `json:"music"`
		Time  int    `json:"time"`
	}
	if err := json.Unmarshal(data, &song); err != nil {
		job.Fail(err) // a new try cannot help
		return nil
	}
	fmt.Println(song.Music, song.Time)
	return nil
}

// saveFailedJob adds a row to the table failed_jobs of Laravel in MySQL. The
// worker can call it two times for one message, so a row that is already there
// is not an error.
func saveFailedJob(ctx context.Context, job plainsqs.FailedJob) error {
	_, err := db.ExecContext(ctx, `
		INSERT INTO failed_jobs (uuid, connection, queue, payload, exception, failed_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON DUPLICATE KEY UPDATE failed_at = failed_at`,
		job.UUID, job.Connection, job.Queue, string(job.Payload), job.Exception.Error(), job.FailedAt)
	return err
}

// This example sends a failed message again, as queue:retry does in Laravel.
func ExampleQueue_PushRaw() {
	ctx := context.Background()
	queue, err := plainsqs.Connect(ctx, config)
	if err != nil {
		log.Fatal(err)
	}

	uuid := "5fea7756-0ea4-451a-a703-a558b933e274"
	var url string
	var payload []byte
	row := db.QueryRowContext(ctx, `SELECT queue, payload FROM failed_jobs WHERE uuid = ?`, uuid)
	if err := row.Scan(&url, &payload); err != nil {
		log.Fatal(err)
	}
	if _, err := queue.PushRaw(ctx, payload, url); err != nil {
		log.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM failed_jobs WHERE uuid = ?`, uuid); err != nil {
		log.Fatal(err)
	}
}
