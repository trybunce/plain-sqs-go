package plainsqs_test

import (
	"context"
	"log"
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

func ExampleDriver_Dispatch() {
	ctx := context.Background()
	driver, err := plainsqs.Connect(ctx, config)
	if err != nil {
		log.Fatal(err)
	}
	song := map[string]any{"music": "Sail", "time": 259}

	// {"job":"App\\Jobs\\HandlerJob","data":{"music":"Sail","time":259}}
	if _, err := driver.Dispatch(ctx, plainsqs.DispatcherJob{Data: song}); err != nil {
		log.Fatal(err)
	}

	// {"music":"Sail","time":259}
	if _, err := driver.Dispatch(ctx, plainsqs.DispatcherJob{Data: song, Plain: true}); err != nil {
		log.Fatal(err)
	}

	// A different queue and a delay.
	if _, err := driver.Dispatch(ctx, plainsqs.DispatcherJob{Data: song, Queue: "music", Delay: time.Minute}); err != nil {
		log.Fatal(err)
	}

	// A FIFO queue.
	if _, err := driver.Dispatch(ctx, plainsqs.DispatcherJob{Data: song, Queue: "music.fifo", MessageGroupID: "artist-7"}); err != nil {
		log.Fatal(err)
	}
}
