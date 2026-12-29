package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// requestOf is an empty request for a call.
func requestOf(t testing.TB, procedure string) proto.Message {
	_, name, _ := strings.Cut(procedure[1:], "/")
	m := pipberryv1.File_pipberry_v1_log_proto.Services().ByName("LogService").Methods().ByName(protoreflect.Name(name))
	kind, err := protoregistry.GlobalTypes.FindMessageByName(m.Input().FullName())
	if err != nil {
		t.Fatal(err)
	}
	return kind.New().Interface()
}

// Nothing that comes in takes an agent down or comes back as a mistake of its
// own, and what it says it committed is there.
func FuzzAPI(f *testing.F) {
	id := base64.StdEncoding.EncodeToString(producerA[:])
	seeds := map[string][]string{
		"Produce": {
			`{"topic":"orders","producerId":"` + id + `","records":[{"key":"aw==","value":"dg==","headers":[{"key":"h","value":"eA=="},{"key":"h"}]},{"key":""},{"value":"dg=="}]}`,
			`{"topic":"orders","partition":1,"producerId":"` + id + `","sequence":"1","records":[{}]}`, `{"topic":"nope","producerId":"AA=="}`,
		},
		"Fetch":             {`{"topic":"orders","mode":"READ_MODE_FRESH"}`, `{"topic":"orders","partition":3,"offset":"7","maxBytes":1,"maxWaitMs":10}`, `{"topic":"orders","mode":9}`},
		"CommitOffset":      {`{"group":"billing","topic":"orders","offset":"1","member":"m","metadata":"x","onGeneration":"0"}`},
		"FetchOffset":       {`{"group":"billing","topic":"orders"}`},
		"CreateTopic":       {`{"name":"payments","partitions":3,"cgSize":2,"retentionMs":"1000","retentionBytes":"1","maxRecordBytes":100}`, `{"name":"../x","partitions":1}`},
		"AlterTopic":        {`{"name":"orders","partitions":5,"retentionMs":"-1","ifRevision":"1"}`, `{"name":"orders","maxRecordBytes":10}`},
		"DescribeTopic":     {`{"name":"orders"}`},
		"DescribePartition": {`{"topic":"orders","partition":1}`},
		"TakeOverPartition": {`{"topic":"orders"}`},
		"HandOffPartition":  {`{"topic":"orders","partition":1,"successor":"agent-b","force":true}`},
	}
	procedures := slices.Sorted(maps.Keys(calls))
	kinds := []string{"application/json", "application/proto", "application/grpc", "application/grpc-web+proto"}
	for i, p := range procedures {
		_, name, _ := strings.Cut(p[1:], "/")
		for _, body := range append(seeds[name], `{}`) {
			m := requestOf(f, p)
			if err := protojson.Unmarshal([]byte(body), m); err != nil {
				f.Fatal(name, err)
			}
			raw, _ := proto.Marshal(m)
			f.Add(uint8(i), uint8(0), []byte(body), "")
			f.Add(uint8(i), uint8(1), raw, "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
			f.Add(uint8(i), uint8(2+i%2), append([]byte{0, 0, 0, 0, byte(len(raw))}, raw...), "")
		}
	}
	unknown := protowire.AppendVarint(protowire.AppendTag(nil, 6, protowire.VarintType), 1)
	record, _ := proto.Marshal(&pipberryv1.ProduceRequest{Topic: "orders", ProducerId: producerA[:]})
	record = protowire.AppendBytes(protowire.AppendTag(record, 5, protowire.BytesType), unknown)
	f.Add(uint8(slices.Index(procedures, pipberryv1connect.LogServiceProduceProcedure)), uint8(1), record, "")
	fromJSON, fromWire := protojson.UnmarshalOptions{DiscardUnknown: true}, proto.UnmarshalOptions{DiscardUnknown: true}
	var a *Agent
	var h http.Handler
	left, producers := 0, uint64(0)
	f.Cleanup(func() {
		if a != nil {
			a.Close()
		}
	})
	post := func(t *testing.T, patience time.Duration, procedure, kind, parent string, body []byte) *httptest.ResponseRecorder {
		ctx, cancel := context.WithTimeout(t.Context(), patience)
		defer cancel()
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, procedure, bytes.NewReader(body))
		req.Header.Set("Content-Type", kind)
		req.Header.Set("Traceparent", parent)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	f.Fuzz(func(t *testing.T, call, kind uint8, body []byte, parent string) {
		procedure, as := procedures[int(call)%len(procedures)], int(kind)%len(kinds)
		in := requestOf(t, procedure)
		readable := as == 0 && fromJSON.Unmarshal(body, in) == nil || as == 1 && fromWire.Unmarshal(body, in) == nil
		if n, ok := in.(interface{ GetPartitions() uint32 }); ok && n.GetPartitions() > 16 || as > 1 && strings.Contains(procedure, "rTopic") {
			t.Skip("an administrator may ask for more than fits in here")
		}
		if left == 0 {
			if a != nil {
				a.Close()
			}
			var err error
			if a, err = StartAgent(t.Context(), testAgentConfig(memory.New(memory.Config{}), "agent-a")); err != nil {
				t.Fatal(err)
			}
			if _, err := a.CreateTopic(t.Context(), topics.Create{Name: "orders", Partitions: 4, CGSize: 2}); err != nil {
				t.Fatal(err)
			}
			h, left = NewHandler(a, HTTPConfig{MaxRequestBytes: 1 << 20}), 500
		}
		left--
		if slices.Equal(calls[procedure], toChange) {
			left = 0 // The next one shall not suffer from what this one did.
		}
		rec := post(t, 250*time.Millisecond, procedure, kinds[as], parent, body)
		if as > 1 {
			return
		}
		if rec.Code == http.StatusInternalServerError || rec.Code == http.StatusNotImplemented || !readable && rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: %d %s", procedure, rec.Code, rec.Body)
		}
		sent, produced := in.(*pipberryv1.ProduceRequest)
		if !produced || rec.Code != http.StatusOK {
			return
		}
		var out pipberryv1.ProduceResponse
		if as == 0 && protojson.Unmarshal(rec.Body.Bytes(), &out) != nil || as == 1 && proto.Unmarshal(rec.Body.Bytes(), &out) != nil {
			t.Fatalf("unreadable answer %q", rec.Body)
		}
		answer := func(procedure string, in, out proto.Message) {
			raw, _ := proto.Marshal(in)
			if rec := post(t, time.Minute, procedure, kinds[1], "", raw); rec.Code != http.StatusOK || proto.Unmarshal(rec.Body.Bytes(), out) != nil {
				t.Fatalf("%s: %d %q", procedure, rec.Code, rec.Body)
			}
		}
		if out.Result == pipberryv1.Result_RESULT_DUPLICATE || out.Result == pipberryv1.Result_RESULT_OUT_OF_ORDER_SEQUENCE {
			producers++
			sent.ProducerId, sent.Sequence = binary.BigEndian.AppendUint64(make([]byte, 8), producers), 0
			answer(procedure, sent, &out)
		}
		if out.Result != pipberryv1.Result_RESULT_COMMITTED {
			return
		}
		var got pipberryv1.FetchResponse
		answer(pipberryv1connect.LogServiceFetchProcedure, &pipberryv1.FetchRequest{Topic: sent.Topic, Partition: sent.Partition, Offset: out.FirstOffset, MaxBytes: 8 << 20, Mode: pipberryv1.ReadMode_READ_MODE_FRESH}, &got)
		if got.Result != pipberryv1.Result_RESULT_OK || len(got.Records) != len(sent.Records) || out.LastOffset-out.FirstOffset+1 != uint64(len(sent.Records)) {
			t.Fatalf("committed %v and read %v", &out, &got)
		}
		for i, r := range got.Records {
			back := &pipberryv1.Record{Key: r.Key, Value: r.Value, Headers: r.Headers}
			if want := sent.Records[i]; (want.Key == nil) != (back.Key == nil) || !proto.Equal(want, back) {
				t.Fatalf("sent %v and read %v", want, back)
			}
		}
	})
}

// A request gets in with a token whose hash is in the file, and no other way.
func FuzzTokens(f *testing.F) {
	token, g, err := NewToken("orders-app", []Scope{ScopeProduce, ScopeConsume})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(g.String()+"\n# a comment\n\nplain-token\n", "Bearer "+token)
	f.Add("plain-token", "Bearer plain-token")
	f.Add("plain-token", "plain-token")
	f.Add("a produce sha256:00\n", "Bearer ")
	f.Add("sha256:", "bearer sha256:")
	f.Add(g.String()+"\n"+g.String(), "")
	f.Add(g.String()+" topics=ada.*,shared calls=20/s,1000/day write=1MiB/s read=4MiB/s", "Bearer "+token)
	f.Add(g.String()+" read=1023KiB/day,7B/s topics=a open=9", "Bearer "+token)
	f.Fuzz(func(t *testing.T, file, header string) {
		grants, err := parseGrants("tokens", []byte(file))
		if err != nil {
			return
		}
		var named []string
		for _, g := range grants {
			if g.Name != "" {
				named = append(named, g.String())
			}
		}
		if len(named) > 0 {
			again, err := parseGrants("tokens", []byte(strings.Join(named, "\n")))
			if err != nil || len(again) != len(named) {
				t.Fatalf("%q does not come back: %v %v", named, again, err)
			}
			for i, g := range again {
				if g.String() != named[i] {
					t.Fatalf("%q comes back as %q", named[i], g)
				}
				for _, topic := range g.Limits.Topics {
					name := strings.TrimSuffix(topic, "*")
					if longer := g.Limits.reaches(name + "\x00"); !g.Limits.reaches(name) || longer != slices.ContainsFunc(g.Limits.Topics, func(t string) bool {
						start, open := strings.CutSuffix(t, "*")
						return open && strings.HasPrefix(name, start)
					}) || g.Limits.reaches("") {
						t.Fatalf("%q reaches the wrong topics", topic)
					}
				}
			}
		}
		r, err := newReread(nil, func() (users, error) { return users{}.next(grants), nil })
		if err != nil {
			t.Fatal(err)
		}
		sent, bearer := strings.CutPrefix(header, "Bearer ")
		for _, needs := range [][]Scope{toProduce, toChange, nil} {
			want := bearer && slices.ContainsFunc(grants, func(g Grant) bool {
				return g.hash == sha256.Sum256([]byte(sent)) && slices.ContainsFunc(g.Scopes, func(s Scope) bool { return slices.Contains(needs, s) })
			})
			if _, refused := (&Tokens{r}).admit(http.Header{"Authorization": {header}}, needs); (refused == nil) != want {
				t.Fatalf("%q gets in for %v: %v, and not %v", header, needs, refused == nil, want)
			}
		}
	})
}
