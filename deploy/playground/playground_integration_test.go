//go:build integration

package main

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	aws3 "github.com/aws/aws-sdk-go-v2/service/s3"

	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

// The program itself next to a MinIO, stopped and started again in between.
func TestIntegrationTheProgram(t *testing.T) {
	endpoint, bucket := cmp.Or(os.Getenv("PIPBERRY_S3_ENDPOINT"), "http://127.0.0.1:19000"), fmt.Sprintf("pipberry-playground-%d", time.Now().UnixNano())
	secrets := map[string]string{
		"PIPBERRY_S3_ACCESS_KEY": cmp.Or(os.Getenv("PIPBERRY_S3_ACCESS_KEY"), "pipberry"),
		"PIPBERRY_S3_SECRET_KEY": cmp.Or(os.Getenv("PIPBERRY_S3_SECRET_KEY"), "pipberry-local-only"),
	}
	start := func() (url string, stop func()) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := ln.Addr().String()
		_ = ln.Close()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- run(ctx, []string{"--listen", addr, "--store", endpoint, "--bucket", bucket}, func(k string) string { return secrets[k] })
		}()
		eventually(t, "open", func() bool {
			res, err := http.Get("http://" + addr + "/status")
			if err != nil {
				return false
			}
			_ = res.Body.Close()
			return res.StatusCode == http.StatusOK
		})
		return "http://" + addr, func() {
			cancel()
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
	}

	began := time.Now().UTC().Truncate(aDay)
	const records = 500
	value := bytes.Repeat([]byte("v"), 1000)
	ctx := t.Context()
	url, stop := start()
	c, mine := visit(t, url)
	producer := c.Producer(mine.Topic, pipberry.ProducerOptions{})
	for i := range records {
		producer.SendTo(ctx, uint32(i%partitions), pipberry.Record{Value: value})
	}
	if err := producer.Close(ctx); err != nil {
		t.Fatal(err)
	}
	stop()

	url, stop = start()
	defer stop()
	c, err := pipberry.Dial(ctx, url, pipberry.WithToken(mine.Token))
	if err != nil {
		t.Fatal(err)
	}
	read := 0
	for part := range uint32(partitions) {
		from := c.Consumer(mine.Topic, part, pipberry.StopAtEnd(), pipberry.Fresh())
		for from.Next(ctx) {
			if !bytes.Equal(from.Record().Value, value) {
				t.Fatalf("partition %d offset %d", part, from.Record().Offset)
			}
			read++
		}
		if from.Err() != nil {
			t.Fatal(from.Err())
		}
	}
	if read != records {
		t.Errorf("read %d of %d", read, records)
	}
	// MinIO says of everything that it goes when the next day is over.
	client := aws3.New(aws3.Options{
		BaseEndpoint: &endpoint, UsePathStyle: true, Region: "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider(secrets["PIPBERRY_S3_ACCESS_KEY"], secrets["PIPBERRY_S3_SECRET_KEY"], ""),
	})
	all, err := client.ListObjectsV2(ctx, &aws3.ListObjectsV2Input{Bucket: &bucket})
	if err != nil || len(all.Contents) < 5 {
		t.Fatalf("%v: %+v", err, all)
	}
	for _, o := range all.Contents {
		head, err := client.HeadObject(ctx, &aws3.HeadObjectInput{Bucket: &bucket, Key: o.Key})
		if err != nil {
			t.Fatal(err)
		}
		got, want := aws.ToString(head.Expiration), began.Add(2*aDay)
		if !strings.Contains(got, want.Format(http.TimeFormat)) && time.Now().Before(began.Add(aDay)) {
			t.Errorf("%s: %q, want %v", *o.Key, got, want)
		}
	}
}
