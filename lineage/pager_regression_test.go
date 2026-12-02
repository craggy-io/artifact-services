package lineage

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/craggy-io/artifact-services/provenance"
)

// A reader that lists every activity record a page at a time and then walks a
// lineage leaves one snapshot behind per read, for fifteen minutes. The 129th
// such read was once refused, and with it every paged read of the store until
// the snapshots expired. However many reads came before, each must succeed.
func TestManyPagedReadsNeverExhaustSnapshots(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	const activities = 300
	source := provenance.Ref{Artifact: string(f.artifact(ctx, "source", "source"))}
	made := provenance.Ref{Artifact: string(f.artifact(ctx, "made", "made"))}
	finding := provenance.Ref{Artifact: string(f.artifact(ctx, "finding", "finding"))}
	for i := range activities {
		f.record(Record{ID: ID(fmt.Sprintf("run-%03d", i)), Activity: &Activity{Kind: "run", Inputs: []provenance.Ref{source}, Outputs: []provenance.Ref{made}}})
	}
	f.record(Record{ID: "made-from-source", Relationship: &Relationship{Kind: "derived-from", From: made, To: source}})
	f.record(Record{ID: "finding-from-made", Relationship: &Relationship{Kind: "derived-from", From: finding, To: made}})

	listAll := func(call int) {
		t.Helper()
		q := Query{Kind: "activity", Limit: 100, IncludeInternal: true}
		count := 0
		for {
			page, err := f.service.List(ctx, q)
			if err != nil {
				t.Fatalf("call %d: list: %v", call, err)
			}
			count += len(page.Records)
			if page.NextCursor == "" {
				break
			}
			q.Cursor = page.NextCursor
		}
		if count != activities {
			t.Fatalf("call %d: listed %d activities, want %d", call, count, activities)
		}
	}
	walk := func(call int, q TraversalQuery, edges int) {
		t.Helper()
		got := 0
		for {
			page, err := f.service.Traverse(ctx, q)
			if err != nil {
				t.Fatalf("call %d: traverse %s: %v", call, q.Direction, err)
			}
			got += len(page.Edges)
			if page.NextCursor == "" {
				break
			}
			q.Cursor = page.NextCursor
		}
		if got != edges {
			t.Fatalf("call %d: traverse %s: %d edges, want %d", call, q.Direction, got, edges)
		}
	}
	// An unfinished listing, held across the reads that follow.
	held, err := f.service.List(ctx, Query{Kind: "activity", Limit: 100})
	if err != nil || held.NextCursor == "" {
		t.Fatal(held.NextCursor, err)
	}
	for call := range 400 {
		listAll(call)
		// Limit 1 keeps the walk's snapshot too: two edges, a page each.
		walk(call, TraversalQuery{Root: finding, Direction: "outgoing", Limit: 1}, 2)
		walk(call, TraversalQuery{Root: source, Direction: "incoming", MaxDepth: 1}, 1)
	}
	// The held cursor is older than the 128 snapshots kept: it is refused as a
	// cursor, and the same listing started again answers.
	if _, err := f.service.List(ctx, Query{Kind: "activity", Limit: 100, Cursor: held.NextCursor}); !errors.Is(err, ErrCursor) {
		t.Fatalf("a cursor displaced by 400 later snapshots: %v, want ErrCursor", err)
	}
	listAll(400)
}
