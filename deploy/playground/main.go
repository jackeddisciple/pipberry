// Command playground is a Pipberry for strangers. Whoever asks gets a token
// that is held to a topic of its own and to a share of the machine, and at
// midnight UTC all of it begins anew. See docs/playground.md.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	aws3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/jackeddisciple/pipberry/internal/server"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Getenv)
	stop()
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "playground:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, getenv func(string) string) error {
	s := defaults()
	flags := flag.NewFlagSet("playground", flag.ContinueOnError)
	listen := flags.String("listen", "127.0.0.1:9090", "address to serve on")
	endpoint := flags.String("store", "http://127.0.0.1:19000", "the MinIO next to it")
	bucket := flags.String("bucket", "playground", "bucket of its own, of which nothing is kept")
	flags.IntVar(&s.Tokens, "tokens", s.Tokens, "tokens a day")
	flags.IntVar(&s.PerAddress, "per-address", s.PerAddress, "how many of them one address gets")
	flags.StringVar(&s.AddressHeader, "address-header", "", "header in which the proxy in front says who asks")
	limits := flags.String("limits", strings.Join(s.Limits, " "), "of each token, as in a tokens file")
	if err := flags.Parse(args); err != nil {
		return err
	}
	s.Limits = strings.Fields(*limits)
	if _, _, err := s.token("guest"); err != nil {
		return err
	}
	if !ownStore(*endpoint) {
		return fmt.Errorf("refusing %q: a playground uses a MinIO next to it and nothing that anybody bills for", *endpoint)
	}
	at := s3.Config{Endpoint: *endpoint, Bucket: *bucket, PathStyle: true, AccessKey: getenv("PIPBERRY_S3_ACCESS_KEY"), SecretKey: getenv("PIPBERRY_S3_SECRET_KEY")}
	on, err := s3.New(ctx, at)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	log := server.NewLogger(os.Stderr, server.LogText, slog.LevelInfo)
	p := newPlayground(s, func(prefix string) store.Store { return on.Below(prefix) }, log)
	srv := server.NewHTTPServer("", p.handler(), nil, log)
	failed := make(chan error, 1)
	go func() { failed <- server.Serve(srv, ln) }()
	log.Info("playground", "listen", ln.Addr().String(), "store", *endpoint, "tokens", s.Tokens, "limits", *limits)

	days, end := context.WithCancel(ctx)
	defer end()
	over := make(chan struct{})
	go func() {
		defer close(over)
		if prepare(days, on, at, log) {
			p.run(days)
		}
	}()
	select {
	case err = <-failed:
	case <-ctx.Done():
		last, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(last)
	}
	end()
	<-over
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// prepare waits for the store and tells it to forget.
func prepare(ctx context.Context, on *s3.Store, at s3.Config, log *slog.Logger) bool {
	for {
		err := on.EnsureBucket(ctx)
		if err == nil {
			err = expire(ctx, at)
		}
		if err == nil {
			return true
		}
		log.Warn("waiting for the store", "err", err)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(time.Second):
		}
	}
}

// expire has the store delete by itself what is older than a day, which begins
// at midnight UTC there too. What was written on one day so goes when the next
// is over, and no code of ours ever deletes a log: docs/adr/047-a-day-is-a-cluster.md.
func expire(ctx context.Context, at s3.Config) error {
	ctx, cancel := context.WithTimeout(ctx, s3.DefaultRequestTimeout)
	defer cancel()
	client := aws3.New(aws3.Options{
		BaseEndpoint: &at.Endpoint, UsePathStyle: at.PathStyle, Region: s3.DefaultRegion,
		Credentials: credentials.NewStaticCredentialsProvider(at.AccessKey, at.SecretKey, ""),
	})
	_, err := client.PutBucketLifecycleConfiguration(ctx, &aws3.PutBucketLifecycleConfigurationInput{
		Bucket: &at.Bucket,
		LifecycleConfiguration: &types.BucketLifecycleConfiguration{Rules: []types.LifecycleRule{{
			ID: aws.String("yesterday"), Status: types.ExpirationStatusEnabled,
			Filter:     &types.LifecycleRuleFilter{Prefix: aws.String("")},
			Expiration: &types.LifecycleExpiration{Days: aws.Int32(1)},
		}}},
	})
	return err
}

// version is what the agent says it is.
func version() string {
	if b, ok := debug.ReadBuildInfo(); ok && b.Main.Version != "" && b.Main.Version != "(devel)" {
		return strings.TrimPrefix(b.Main.Version, "v")
	}
	return "playground"
}
