package aggregator

import (
	"context"
	"fmt"
	"strconv"
)

// TraceNode is a span in the distributed trace tree returned by the query API.
type TraceNode struct {
	TraceID     string       `json:"trace_id"`
	SpanID      string       `json:"span_id"`
	ParentID    string       `json:"parent_id,omitempty"`
	ServiceName string       `json:"service_name"`
	Name        string       `json:"name"`
	DurationNS  int64        `json:"duration_ns"`
	StartTimeNS int64        `json:"start_time_ns"`
	HasError    bool         `json:"has_error"`
	PayloadRef  string       `json:"payload_ref,omitempty"`
	Children    []*TraceNode `json:"children,omitempty"`
}

// TraceGraph is the full multi-hop execution path for a trace.
type TraceGraph struct {
	TraceID string       `json:"trace_id"`
	Root    *TraceNode   `json:"root"`
	Spans   []*TraceNode `json:"spans"`
}

// GetTraceGraph loads span metadata from Redis and builds a parent-child tree.
func (idx *Indexer) GetTraceGraph(ctx context.Context, traceID string) (*TraceGraph, error) {
	spanIDs, err := idx.client.SMembers(ctx, keyTraceSpanSet+traceID+":spans").Result()
	if err != nil {
		return nil, fmt.Errorf("smembers trace spans: %w", err)
	}
	if len(spanIDs) == 0 {
		return nil, fmt.Errorf("trace not found: %s", traceID)
	}

	nodes := make(map[string]*TraceNode, len(spanIDs))
	for _, spanID := range spanIDs {
		key := keySpanHashPrefix + traceID + ":" + spanID
		fields, err := idx.client.HGetAll(ctx, key).Result()
		if err != nil {
			return nil, fmt.Errorf("hgetall %s: %w", key, err)
		}
		node, err := nodeFromHash(traceID, fields)
		if err != nil {
			return nil, err
		}
		nodes[spanID] = node
	}

	var roots []*TraceNode
	for _, node := range nodes {
		if node.ParentID == "" || node.ParentID == "0000000000000000" {
			roots = append(roots, node)
			continue
		}
		parent, ok := nodes[node.ParentID]
		if !ok {
			roots = append(roots, node)
			continue
		}
		parent.Children = append(parent.Children, node)
	}

	graph := &TraceGraph{
		TraceID: traceID,
		Spans:   make([]*TraceNode, 0, len(nodes)),
	}
	for _, n := range nodes {
		graph.Spans = append(graph.Spans, n)
	}
	if len(roots) == 1 {
		graph.Root = roots[0]
	} else if len(roots) > 0 {
		graph.Root = &TraceNode{
			TraceID:     traceID,
			SpanID:      "synthetic-root",
			Name:        "trace-root",
			ServiceName: "timbermesh",
			Children:    roots,
		}
	}
	return graph, nil
}

func nodeFromHash(traceID string, fields map[string]string) (*TraceNode, error) {
	dur, _ := strconv.ParseInt(fields["duration_ns"], 10, 64)
	start, _ := strconv.ParseInt(fields["start_time_ns"], 10, 64)
	hasErr, _ := strconv.ParseBool(fields["has_error"])
	ref := fields["payload_uri"]
	if ref == "" {
		ref = fields["payload_local"]
	}
	return &TraceNode{
		TraceID:     traceID,
		SpanID:      fields["span_id"],
		ParentID:    fields["parent_id"],
		ServiceName: fields["service_name"],
		Name:        fields["name"],
		DurationNS:  dur,
		StartTimeNS: start,
		HasError:    hasErr,
		PayloadRef:  ref,
	}, nil
}
