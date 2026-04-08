package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	messagesVisible = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "sqs_messages_visible",
			Help: "Approximate number of visible messages in the SQS queue",
		},
		[]string{"queue_name"},
	)
	messagesNotVisible = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "sqs_messages_not_visible",
			Help: "Approximate number of messages in flight",
		},
		[]string{"queue_name"},
	)
	messagesDelayed = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "sqs_messages_delayed",
			Help: "Approximate number of delayed messages",
		},
		[]string{"queue_name"},
	)
	scrapeErrors = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "sqs_scrape_errors_total",
			Help: "Total number of SQS scrape errors",
		},
	)
)

func init() {
	prometheus.MustRegister(messagesVisible, messagesNotVisible, messagesDelayed, scrapeErrors)
}

type queueConfig struct {
	url  string
	name string
}

func parseQueueURLs(raw string) []queueConfig {
	var queues []queueConfig
	for _, u := range strings.Split(raw, ",") {
		u = strings.TrimSpace(u)
		if u == "" {
			continue
		}
		parts := strings.Split(u, "/")
		name := parts[len(parts)-1]
		queues = append(queues, queueConfig{url: u, name: name})
	}
	return queues
}

func pollQueues(ctx context.Context, client *sqs.Client, queues []queueConfig, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	// Poll immediately on start
	fetchAll(ctx, client, queues)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fetchAll(ctx, client, queues)
		}
	}
}

func fetchAll(ctx context.Context, client *sqs.Client, queues []queueConfig) {
	var wg sync.WaitGroup
	for _, q := range queues {
		wg.Add(1)
		go func(q queueConfig) {
			defer wg.Done()
			fetchQueue(ctx, client, q)
		}(q)
	}
	wg.Wait()
}

func fetchQueue(ctx context.Context, client *sqs.Client, q queueConfig) {
	output, err := client.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl: aws.String(q.url),
		AttributeNames: []types.QueueAttributeName{
			types.QueueAttributeNameApproximateNumberOfMessages,
			types.QueueAttributeNameApproximateNumberOfMessagesNotVisible,
			types.QueueAttributeNameApproximateNumberOfMessagesDelayed,
		},
	})
	if err != nil {
		log.Printf("error fetching queue %s: %v", q.name, err)
		scrapeErrors.Inc()
		return
	}

	if v, ok := output.Attributes[string(types.QueueAttributeNameApproximateNumberOfMessages)]; ok {
		if n, err := strconv.ParseFloat(v, 64); err == nil {
			messagesVisible.WithLabelValues(q.name).Set(n)
		}
	}
	if v, ok := output.Attributes[string(types.QueueAttributeNameApproximateNumberOfMessagesNotVisible)]; ok {
		if n, err := strconv.ParseFloat(v, 64); err == nil {
			messagesNotVisible.WithLabelValues(q.name).Set(n)
		}
	}
	if v, ok := output.Attributes[string(types.QueueAttributeNameApproximateNumberOfMessagesDelayed)]; ok {
		if n, err := strconv.ParseFloat(v, 64); err == nil {
			messagesDelayed.WithLabelValues(q.name).Set(n)
		}
	}

	log.Printf("queue=%s visible=%s in_flight=%s delayed=%s",
		q.name,
		output.Attributes[string(types.QueueAttributeNameApproximateNumberOfMessages)],
		output.Attributes[string(types.QueueAttributeNameApproximateNumberOfMessagesNotVisible)],
		output.Attributes[string(types.QueueAttributeNameApproximateNumberOfMessagesDelayed)],
	)
}

func main() {
	queueURLs := os.Getenv("SQS_QUEUE_URLS")
	if queueURLs == "" {
		log.Fatal("SQS_QUEUE_URLS is required (comma-separated)")
	}

	region := os.Getenv("AWS_REGION")
	if region == "" {
		region = "us-east-1"
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "9106"
	}

	intervalStr := os.Getenv("POLL_INTERVAL_SECONDS")
	interval := 10 * time.Second
	if intervalStr != "" {
		if v, err := strconv.Atoi(intervalStr); err == nil {
			interval = time.Duration(v) * time.Second
		}
	}

	queues := parseQueueURLs(queueURLs)
	if len(queues) == 0 {
		log.Fatal("no valid queue URLs provided")
	}

	// Build AWS config
	var opts []func(*config.LoadOptions) error
	opts = append(opts, config.WithRegion(region))

	accessKey := os.Getenv("AWS_ACCESS_KEY_ID")
	secretKey := os.Getenv("AWS_SECRET_ACCESS_KEY")
	if accessKey != "" && secretKey != "" {
		sessionToken := os.Getenv("AWS_SESSION_TOKEN")
		opts = append(opts, config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(accessKey, secretKey, sessionToken),
		))
	}

	cfg, err := config.LoadDefaultConfig(context.Background(), opts...)
	if err != nil {
		log.Fatalf("unable to load AWS config: %v", err)
	}

	client := sqs.NewFromConfig(cfg)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go pollQueues(ctx, client, queues, interval)

	http.Handle("/metrics", promhttp.Handler())
	http.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "ok")
	})

	log.Printf("starting sqs-exporter on :%s (polling %d queues every %s)", port, len(queues), interval)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}
