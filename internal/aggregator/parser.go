package aggregator

import (
	"bytes"
	"encoding/hex"
	"sync"

	collectorpb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

var (
	exportRequestPool = sync.Pool{
		New: func() any {
			return &collectorpb.ExportTraceServiceRequest{}
		},
	}
	spanMetaSlicePool = sync.Pool{
		New: func() any {
			s := make([]SpanMeta, 0, 32)
			return &s
		},
	}
)

// Parser decodes OTLP protobuf export requests from Kafka message payloads.
type Parser struct{}

// NewParser returns a stateless OTLP parser.
func NewParser() *Parser {
	return &Parser{}
}

// ParseTraces unmarshals OTLP trace data and returns span metadata records.
// The returned slice is owned by the caller and must not be retained across calls.
func (p *Parser) ParseTraces(payload []byte) ([]SpanMeta, error) {
	req := exportRequestPool.Get().(*collectorpb.ExportTraceServiceRequest)
	defer func() {
		proto.Reset(req)
		exportRequestPool.Put(req)
	}()

	if err := proto.Unmarshal(payload, req); err != nil {
		return nil, err
	}

	bufPtr := spanMetaSlicePool.Get().(*[]SpanMeta)
	out := (*bufPtr)[:0]

	for _, rs := range req.ResourceSpans {
		service := serviceName(rs.GetResource())
		for _, ss := range rs.GetScopeSpans() {
			for _, sp := range ss.GetSpans() {
				meta := SpanMeta{
					TraceID:     formatID(sp.GetTraceId()),
					SpanID:      formatID(sp.GetSpanId()),
					ParentID:    formatID(sp.GetParentSpanId()),
					ServiceName: service,
					Name:        sp.GetName(),
					DurationNS:  spanDurationNS(sp),
					StartTimeNS: int64(sp.GetStartTimeUnixNano()),
					HasError:    spanHasError(sp),
				}
				if meta.TraceID == "" || meta.SpanID == "" {
					continue
				}
				out = append(out, meta)
			}
		}
	}

	result := make([]SpanMeta, len(out))
	copy(result, out)
	*bufPtr = out
	spanMetaSlicePool.Put(bufPtr)

	return result, nil
}

// ParseExportRequest supports wrapped collector requests (same wire format).
func (p *Parser) ParseExportRequest(payload []byte) ([]SpanMeta, error) {
	if len(payload) == 0 {
		return nil, nil
	}
	// Some exporters may prefix messages; OTLP kafka exporter sends raw ExportTraceServiceRequest.
	return p.ParseTraces(payload)
}

func serviceName(res *resourcepb.Resource) string {
	if res == nil {
		return "unknown"
	}
	for _, attr := range res.GetAttributes() {
		if attr.GetKey() == "service.name" {
			return stringAttrValue(attr.GetValue())
		}
	}
	return "unknown"
}

func stringAttrValue(v *commonpb.AnyValue) string {
	if v == nil {
		return ""
	}
	switch x := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return x.StringValue
	default:
		return ""
	}
}

func spanDurationNS(sp *tracepb.Span) int64 {
	start := sp.GetStartTimeUnixNano()
	end := sp.GetEndTimeUnixNano()
	if end > start {
		return int64(end - start)
	}
	return 0
}

func spanHasError(sp *tracepb.Span) bool {
	if st := sp.GetStatus(); st != nil && st.GetCode() == tracepb.Status_STATUS_CODE_ERROR {
		return true
	}
	for _, attr := range sp.GetAttributes() {
		if attr.GetKey() == "error" || attr.GetKey() == "exception.type" {
			return true
		}
	}
	return false
}

func formatID(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	dst := make([]byte, hex.EncodedLen(len(b)))
	hex.Encode(dst, b)
	return string(dst)
}

// IsOTLPTracePayload performs a cheap magic-byte check before full unmarshal.
func IsOTLPTracePayload(payload []byte) bool {
	return len(payload) > 2 && !bytes.Equal(payload[:4], []byte("{\"re"))
}
