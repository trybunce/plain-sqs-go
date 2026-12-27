package plainsqs

import "testing"

const testPrefix = "https://sqs.eu-west-1.amazonaws.com/123456789012"

func TestQueueURL(t *testing.T) {
	tests := []struct{ name, prefix, defaultQueue, queue, want string }{
		{"name", testPrefix, "", "music", testPrefix + "/music"},
		{"prefix with a slash at the end", testPrefix + "/", "", "music", testPrefix + "/music"},
		{"FIFO name", testPrefix, "", "music.fifo", testPrefix + "/music.fifo"},
		{"URL", testPrefix, "", "https://example.com/1/music", "https://example.com/1/music"},
		{"URL and no prefix", "", "", "https://example.com/1/music", "https://example.com/1/music"},
		{"default name", testPrefix, "updates", "", testPrefix + "/updates"},
		{"default URL", "", "https://example.com/1/updates", "", "https://example.com/1/updates"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := Config{Prefix: test.prefix, Queue: test.defaultQueue}
			got, err := cfg.queueURL(test.queue)
			if err != nil {
				t.Fatal(err)
			}
			if got != test.want {
				t.Errorf("got %s, want %s", got, test.want)
			}
		})
	}
}

func TestQueueURLError(t *testing.T) {
	tests := []struct {
		name  string
		cfg   Config
		queue string
	}{
		{"name and no prefix", Config{}, "music"},
		{"no queue and no default", Config{Prefix: testPrefix}, ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got, err := test.cfg.queueURL(test.queue); err == nil {
				t.Errorf("got %s, want an error", got)
			}
		})
	}
}

func TestHandlerName(t *testing.T) {
	cfg := Config{
		Handlers:       map[string]string{"music": "MusicJob", "orders.fifo": "OrderJob"},
		DefaultHandler: "DefaultJob",
	}
	tests := []struct{ name, url, want string }{
		{"queue in the map", testPrefix + "/music", "MusicJob"},
		{"FIFO queue in the map", testPrefix + "/orders.fifo", "OrderJob"},
		{"queue not in the map", testPrefix + "/other", "DefaultJob"},
		{"queue name with a different letter case", testPrefix + "/Music", "DefaultJob"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := cfg.handlerName(test.url); got != test.want {
				t.Errorf("got %s, want %s", got, test.want)
			}
		})
	}
}
