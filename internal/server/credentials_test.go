package server

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
	"github.com/jackeddisciple/pipberry/internal/store/s3/s3test"
)

// Somebody renews the credentials too late. Nothing halts over that: appends
// wait, and go on by themselves with the new ones.
func TestAppendsWaitForNewCredentials(t *testing.T) {
	const partitions = 3
	srv := s3test.New()
	defer srv.Close()
	var good atomic.Value
	var refused atomic.Int64
	good.Store("first")
	inner := srv.Config.Handler
	srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Amz-Security-Token") != good.Load() {
			refused.Add(1)
			w.WriteHeader(http.StatusForbidden)
			return
		}
		inner.ServeHTTP(w, r)
	})
	dir := t.TempDir()
	conf, creds := filepath.Join(dir, "config"), filepath.Join(dir, "creds.json")
	write := func(path, body string) {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	renew := func(token string, left time.Duration) {
		write(creds+".new", fmt.Sprintf(`{"Version": 1, "AccessKeyId": "k", "SecretAccessKey": %q, "SessionToken": %q, "Expiration": %q}`, "of "+token, token, time.Now().Add(left).UTC().Format(time.RFC3339)))
		if err := os.Rename(creds+".new", creds); err != nil {
			t.Fatal(err)
		}
	}
	write(conf, "[default]\ncredential_process = cat "+creds+"\n")
	for k, v := range map[string]string{"AWS_CONFIG_FILE": conf, "AWS_SHARED_CREDENTIALS_FILE": os.DevNull, "AWS_ACCESS_KEY_ID": "", "AWS_SECRET_ACCESS_KEY": "", "AWS_PROFILE": ""} {
		t.Setenv(k, v)
	}
	renew("first", time.Minute)
	bucket, err := s3.New(context.Background(), s3.Config{Endpoint: srv.URL, Bucket: "b", PathStyle: true})
	if err != nil {
		t.Fatal(err)
	}
	a := startAgent(t, bucket, "a")
	mustCreate(t, a, "orders", partitions)

	ctx, stop := context.WithCancel(testCtx(t))
	defer stop()
	var acked [partitions]atomic.Uint64
	var wg sync.WaitGroup
	for p := range uint32(partitions) {
		wg.Go(func() {
			for seq := uint64(0); ctx.Err() == nil; {
				res, err := a.Produce(ctx, writer.Produce{Topic: "orders", Partition: p, Producer: producerA, Seq: seq, Records: recs("r", 1)})
				if err == nil && (res.Code == core.Committed || res.Code == core.Duplicate) {
					acked[p].Store(seq + 1)
					seq++
				}
			}
		})
	}
	past := func(n uint64) func() bool {
		return func() bool {
			for p := range acked {
				if acked[p].Load() < n {
					return false
				}
			}
			return true
		}
	}
	eventually(t, "appends", past(20))
	good.Store("second")
	eventually(t, "refusals", func() bool { return refused.Load() > 12 })
	had := max(acked[0].Load(), acked[1].Load(), acked[2].Load())
	renew("second", time.Hour)
	eventually(t, "appends with the new credentials", past(had+20))
	stop()
	wg.Wait()
	for p := range uint32(partitions) {
		info, refused, err := a.DescribePartition(testCtx(t), "orders", p)
		if err != nil || refused != nil || info.Epoch != 1 {
			t.Errorf("partition %d: %+v %v %v", p, info, refused, err)
		}
	}
}
