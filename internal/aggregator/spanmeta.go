package aggregator

// SpanMeta is normalized trace metadata extracted from OTLP payloads.
type SpanMeta struct {
	TraceID     string
	SpanID      string
	ParentID    string
	ServiceName string
	Name        string
	DurationNS  int64
	StartTimeNS int64
	HasError      bool
	PayloadLocal  string
}
