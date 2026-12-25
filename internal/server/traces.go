package server

import (
	"context"
	"fmt"
	"net/url"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/jackeddisciple/pipberry/internal/core/writer"
)

// Attributes of spans. Like logs, spans never have keys or values of records.
const (
	attrTopic      = attribute.Key("pipberry.topic")
	attrPartition  = attribute.Key("pipberry.partition")
	attrRecords    = attribute.Key("pipberry.records")
	attrResult     = attribute.Key("pipberry.result")
	attrCG         = attribute.Key("pipberry.cg")
	attrGeneration = attribute.Key("pipberry.generation")
	attrEpoch      = attribute.Key("pipberry.epoch")
	attrAttempt    = attribute.Key("pipberry.attempt")
	attrOutcome    = attribute.Key("pipberry.outcome")
	attrCreates    = attribute.Key("pipberry.creates")
	attrSegment    = attribute.Key("pipberry.segment")
)

type TracesConfig struct {
	// Endpoint is the URL of an OpenTelemetry collector that takes OTLP over
	// HTTP. Without a path it is asked at /v1/traces.
	Endpoint string
	// Ratio is the share of appends without trouble that are traced.
	Ratio                   float64
	Agent, Cluster, Version string
}

func NewTraces(ctx context.Context, c TracesConfig) (*sdk.TracerProvider, error) {
	u, err := url.Parse(c.Endpoint)
	if err != nil || u.Host == "" || u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("traces: %q is not an http or https URL", c.Endpoint)
	}
	if u.Path == "" || u.Path == "/" {
		u.Path = "/v1/traces"
	}
	exp, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(u.String()))
	if err != nil {
		return nil, fmt.Errorf("traces: %w", err)
	}
	who := resource.NewSchemaless(attribute.String("service.name", "pipberry"), attribute.String("service.instance.id", c.Agent), attribute.String("service.version", c.Version), attribute.String("pipberry.cluster", c.Cluster))
	return sdk.NewTracerProvider(sdk.WithBatcher(exp), sdk.WithResource(who), sdk.WithSampler(SampleOdd(c.Ratio))), nil
}

// SampleOdd takes every append whose commit was not plain, those that the
// caller traces, and ratio of the others.
func SampleOdd(ratio float64) sdk.Sampler { return oddSampler{sdk.TraceIDRatioBased(ratio)} }

type oddSampler struct{ rest sdk.Sampler }

func (s oddSampler) Description() string { return "odd or " + s.rest.Description() }

func (s oddSampler) ShouldSample(p sdk.SamplingParameters) sdk.SamplingResult {
	parent := trace.SpanContextFromContext(p.ParentContext)
	take := sdk.SamplingResult{Decision: sdk.RecordAndSample, Tracestate: parent.TraceState()}
	if parent.IsSampled() {
		return take
	}
	for _, kv := range p.Attributes {
		if kv.Key == attrOutcome && kv.Value.AsString() != string(writer.Committed) {
			return take
		}
	}
	if parent.IsValid() {
		return sdk.SamplingResult{Decision: sdk.Drop, Tracestate: parent.TraceState()}
	}
	return s.rest.ShouldSample(p)
}

var traceContext propagation.TraceContext

// traced is an append and its stages as spans. They are made once it is over,
// when it is known whether it is worth a trace. The writer has a clock of its
// own: the outcome was known when the answer came.
func (a *Agent) traced(ctx context.Context, p *writer.Produce, r writer.Result, err error, began time.Time) {
	if a.tracer == nil {
		return
	}
	ended := time.Now()
	at := r.Attempt
	start := []trace.SpanStartOption{trace.WithTimestamp(began), trace.WithSpanKind(trace.SpanKindServer)}
	if at != nil {
		start = append(start, trace.WithAttributes(attrOutcome.String(string(at.Outcome))))
	}
	ctx, root := a.tracer.Start(ctx, "append", start...)
	defer root.End(trace.WithTimestamp(ended))
	if !root.IsRecording() {
		return
	}
	root.SetAttributes(attrTopic.String(p.Topic), attrPartition.Int64(int64(p.Partition)), attrRecords.Int(len(p.Records)))
	switch {
	case err != nil:
		root.SetStatus(codes.Error, err.Error())
	case !r.Code.Succeeded():
		root.SetStatus(codes.Error, r.Reason)
	}
	if err == nil {
		root.SetAttributes(attrResult.String(r.Code.String()))
	}
	if at == nil {
		return
	}
	commit := []attribute.KeyValue{attrCG.String(at.CG), attrGeneration.Int64(int64(at.Gen)), attrEpoch.Int64(int64(at.Epoch)), attrAttempt.String(at.ID)}
	root.SetAttributes(commit...)
	wall := func(d time.Duration) time.Time { return ended.Add(d - at.Decided) }
	stage := func(name string, from, to time.Duration, more ...attribute.KeyValue) {
		_, s := a.tracer.Start(ctx, name, trace.WithTimestamp(wall(from)), trace.WithAttributes(commit...), trace.WithAttributes(more...))
		s.End(trace.WithTimestamp(wall(to)))
	}
	stage("batch", r.Accepted, at.Sealed)
	if at.Segment != "" {
		stage("segment upload", at.Sealed, at.Stored, attrSegment.String(at.Segment))
	}
	sent := at.Decided
	if at.ReadBack > 0 {
		sent = at.ReadBack
	}
	stage("commit create", at.Stored, sent, attrCreates.Int(at.Creates))
	if at.ReadBack > 0 {
		stage("read back", at.ReadBack, at.Decided)
	}
}
