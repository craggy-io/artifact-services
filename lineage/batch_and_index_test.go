package lineage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/craggy-io/artifact-services/artifacts"
	"github.com/craggy-io/artifact-services/backend/backendtest"
	"github.com/craggy-io/artifact-services/observability"
	"github.com/craggy-io/artifact-services/provenance"
)

func TestRecordBatchAtomicityIntraBatchRefsAndIdempotency(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	src1 := f.artifact(ctx, "src1.apk", "apk-1")
	src2 := f.artifact(ctx, "src2.apk", "apk-2")
	out := f.artifact(ctx, "tree.txt", "decompiled")

	inRef1 := provenance.Ref{Version: 1, Artifact: string(src1)}
	inRef2 := provenance.Ref{Version: 1, Artifact: string(src2)}
	outRef := provenance.Ref{Version: 1, Artifact: string(out)}

	// 1. Validation failure on trailing record commits nothing (not even act-fail).
	badBatch := []Record{
		{ID: "act-fail", Activity: &Activity{Kind: "decompile", Inputs: []provenance.Ref{inRef1}, Outputs: []provenance.Ref{outRef}}},
		{ID: "rel-fail-0", Relationship: &Relationship{Kind: "derived-from", From: outRef, To: provenance.Ref{Version: 1, Artifact: "sha256:0000000000000000000000000000000000000000000000000000000000000000"}, Activity: "act-fail"}},
	}
	if _, err := f.service.RecordBatch(ctx, badBatch); !errors.Is(err, artifacts.ErrNotFound) {
		t.Fatalf("badBatch err = %v, want artifacts.ErrNotFound", err)
	}
	if _, err := f.service.Get(ctx, "act-fail"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("act-fail committed despite trailing failure: %v", err)
	}

	// 2. Intra-batch establishing Activity + Relationships + guarded Revision chain.
	goodBatch := []Record{
		{ID: "act-1", Activity: &Activity{Kind: "decompile", Inputs: []provenance.Ref{inRef1, inRef2}, Outputs: []provenance.Ref{outRef}}},
		{ID: "rel-1-0", Relationship: &Relationship{Kind: "derived-from", From: outRef, To: inRef1, Activity: "act-1"}},
		{ID: "rel-1-1", Relationship: &Relationship{Kind: "derived-from", From: outRef, To: inRef2, Activity: "act-1"}},
		{ID: "rev-h1", Revision: &Revision{Artifact: src1, History: "hist", Activity: "act-1"}},
		{ID: "rev-h2", Revision: &Revision{Artifact: out, Parents: []ID{"rev-h1"}, History: "hist", Activity: "act-1"}},
	}
	obs := &observability.Collector{}
	octx := observability.With(ctx, observability.Options{Collector: obs})
	ids, err := f.service.RecordBatch(octx, goodBatch)
	if err != nil {
		t.Fatalf("RecordBatch goodBatch: %v", err)
	}
	wantIDs := []ID{"act-1", "rel-1-0", "rel-1-1", "rev-h1", "rev-h2"}
	if !reflect.DeepEqual(ids, wantIDs) {
		t.Fatalf("ids = %v, want %v", ids, wantIDs)
	}
	head, err := f.service.Head(ctx, "hist")
	if err != nil || head != "rev-h2" {
		t.Fatalf("Head(hist) = %q, %v; want rev-h2", head, err)
	}

	// 3. Full idempotent retry + partial-reuse extension.
	if _, err := f.service.RecordBatch(ctx, goodBatch); err != nil {
		t.Fatalf("idempotent RecordBatch retry: %v", err)
	}
	partial := []Record{
		goodBatch[0], // reused
		{ID: "rel-1-extra", Relationship: &Relationship{Kind: "call-io-from", From: outRef, To: inRef1, Activity: "act-1"}},
	}
	if _, err := f.service.RecordBatch(ctx, partial); err != nil {
		t.Fatalf("partial-reuse RecordBatch: %v", err)
	}

	// 4. Conflicting key inside a batch leaves preceding new records uncommitted.
	conflictBatch := []Record{
		{ID: "act-uncommitted", Activity: &Activity{Kind: "noop"}},
		{ID: "act-1", Activity: &Activity{Kind: "tampered"}},
	}
	var recErr *RecordError
	if _, err := f.service.RecordBatch(ctx, conflictBatch); !errors.Is(err, ErrConflict) || !errors.As(err, &recErr) || recErr.ID != "act-1" || recErr.Committed {
		t.Fatalf("conflictBatch err = %v (recErr=%+v), want uncommitted ErrConflict on act-1", err, recErr)
	}
	if _, err := f.service.Get(ctx, "act-uncommitted"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("act-uncommitted persisted despite batch conflict: %v", err)
	}

	// 5. Intra-batch guarded-history head conflict commits nothing.
	headConflictBatch := []Record{
		{ID: "act-uncommitted-2", Activity: &Activity{Kind: "noop"}},
		{ID: "rev-stale", Revision: &Revision{Artifact: out, Parents: []ID{"rev-h1"}, History: "hist"}},
	}
	if _, err := f.service.RecordBatch(ctx, headConflictBatch); !errors.Is(err, ErrHeadConflict) {
		t.Fatalf("headConflictBatch err = %v, want ErrHeadConflict", err)
	}
	if _, err := f.service.Get(ctx, "act-uncommitted-2"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("act-uncommitted-2 persisted despite head conflict: %v", err)
	}

	// 6. Reopen from disk preserves sequences, heads, and traversal postings.
	if err := f.service.Close(); err != nil {
		t.Fatal(err)
	}
	f.service, err = New(f.artifacts, Options{Root: f.root})
	if err != nil {
		t.Fatal(err)
	}
	trav, err := f.service.Traverse(ctx, TraversalQuery{Root: provenance.Ref{Artifact: string(out)}})
	if err != nil || len(trav.Edges) != 2 {
		t.Fatalf("post-reopen Traverse = %+v, %v; want 2 edges", trav, err)
	}
}

func TestRecordBatchOverSharedMemoryBackend(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	a := f.artifact(ctx, "a.txt", "a")
	b := f.artifact(ctx, "b.txt", "b")

	mem := backendtest.NewMemory()
	shared, err := New(f.artifacts, Options{Journal: mem.Open("lineage")})
	if err != nil {
		t.Fatal(err)
	}
	defer shared.Close()
	peer, err := New(f.artifacts, Options{Journal: mem.Open("lineage")})
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()

	batch := []Record{
		{ID: "act-m", Activity: &Activity{Kind: "xform", Inputs: []provenance.Ref{{Artifact: string(a)}}, Outputs: []provenance.Ref{{Artifact: string(b)}}}},
		{ID: "rel-m", Relationship: &Relationship{Kind: "derived-from", From: provenance.Ref{Artifact: string(b)}, To: provenance.Ref{Artifact: string(a)}, Activity: "act-m"}},
	}
	if _, err := shared.RecordBatch(ctx, batch); err != nil {
		t.Fatalf("shared RecordBatch: %v", err)
	}
	if _, err := shared.RecordBatch(ctx, batch); err != nil {
		t.Fatalf("shared idempotent RecordBatch: %v", err)
	}
	page, err := peer.Traverse(ctx, TraversalQuery{Root: provenance.Ref{Version: 1, Artifact: string(b)}})
	if err != nil || len(page.Edges) != 1 || page.Edges[0].To.Artifact != string(a) {
		t.Fatalf("peer Traverse = %+v, %v", page, err)
	}
}

func TestListSequenceOrderWindowingAndRefIndexHits(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	apk1 := f.artifact(ctx, "1.apk", "one")
	apk2 := f.artifact(ctx, "2.apk", "two")
	noise := f.artifact(ctx, "noise.txt", "noise")

	// Populate 500 unrelated records in a store with IndexedMetadata == nil.
	noiseBatch := make([]Record, 0, 500)
	for i := range 500 {
		noiseBatch = append(noiseBatch, Record{
			ID:       ID(fmt.Sprintf("noise-%04d", i)),
			Activity: &Activity{Kind: "env.exec@1", Outputs: []provenance.Ref{{Artifact: string(noise)}}},
		})
	}
	if _, err := f.service.RecordBatch(ctx, noiseBatch); err != nil {
		t.Fatal(err)
	}

	envRef := provenance.Ref{Version: 1, URL: "env://env_1", Retrieval: "gen=1,lease=2"}
	// Commit lifecycle activities whose IDs sort in reverse of commit sequence!
	lifecycle := []Record{
		{ID: "z-step-1-push", Activity: &Activity{Kind: "env.push@1", Inputs: []provenance.Ref{{Version: 1, Artifact: string(apk1)}}, Outputs: []provenance.Ref{envRef}}},
		{ID: "m-step-2-save", Activity: &Activity{Kind: "env.snapshot.save@1", Inputs: []provenance.Ref{envRef}, Outputs: []provenance.Ref{envRef}}},
		{ID: "g-step-3-push", Activity: &Activity{Kind: "env.push@1", Inputs: []provenance.Ref{{Version: 1, Artifact: string(apk2)}}, Outputs: []provenance.Ref{envRef}}},
		{ID: "a-step-4-load", Activity: &Activity{Kind: "env.snapshot.load@1", Inputs: []provenance.Ref{envRef}, Outputs: []provenance.Ref{envRef}}},
	}
	for _, rec := range lifecycle {
		f.record(rec)
	}

	// Default order sorts by ID ("a-...", "g-...", "m-...", "z-...").
	byID, err := f.service.List(ctx, Query{Kind: "activity", Ref: &envRef})
	if err != nil || len(byID.Records) != 4 || byID.Records[0].ID != "a-step-4-load" || byID.Records[3].ID != "z-step-1-push" {
		t.Fatalf("OrderID got %+v, %v", byID.Records, err)
	}

	// OrderSequence sorts strictly by commit Sequence, and Ref postings scan ONLY the 4 matching records!
	obs := &observability.Collector{}
	octx := observability.With(ctx, observability.Options{Collector: obs})
	var seqIDs []ID
	cursor := ""
	for {
		page, err := f.service.List(octx, Query{Kind: "activity", Ref: &envRef, Order: OrderSequence, Limit: 2, Cursor: cursor})
		if err != nil {
			t.Fatalf("List OrderSequence: %v", err)
		}
		for _, r := range page.Records {
			seqIDs = append(seqIDs, r.ID)
		}
		if cursor = page.NextCursor; cursor == "" {
			break
		}
	}
	wantSeq := []ID{"z-step-1-push", "m-step-2-save", "g-step-3-push", "a-step-4-load"}
	if !reflect.DeepEqual(seqIDs, wantSeq) {
		t.Fatalf("OrderSequence IDs = %v, want %v", seqIDs, wantSeq)
	}
	for scope, m := range obs.Snapshot(observability.SnapshotOptions{}) {
		if scope.Layer == "lineage" && scope.Operation == "list" && m.Counters["scanned"] > 4 {
			t.Fatalf("Ref index lookup scanned %d records, want <= 4", m.Counters["scanned"])
		}
	}

	// After / AsOf sequence windowing on List.
	firstSeq := byID.Records[3].Sequence // z-step-1-push
	thirdSeq := byID.Records[1].Sequence // g-step-3-push
	windowed, err := f.service.List(ctx, Query{Kind: "activity", Ref: &envRef, Order: OrderSequence, After: firstSeq, AsOf: thirdSeq})
	if err != nil || len(windowed.Records) != 2 || windowed.Records[0].ID != "m-step-2-save" || windowed.Records[1].ID != "g-step-3-push" {
		t.Fatalf("windowed List = %+v, %v", windowed.Records, err)
	}
	if _, err := f.service.List(ctx, Query{After: 10, AsOf: 5}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("After > AsOf err = %v, want ErrInvalid", err)
	}
	if _, err := f.service.List(ctx, Query{Order: "random"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad Order err = %v, want ErrInvalid", err)
	}
}

func TestTraverseVersionNormalizationRunMetadataAndSequenceWindow(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	src := f.artifact(ctx, "src.apk", "src")
	mid := f.artifact(ctx, "mid.dex", "mid")
	out := f.artifact(ctx, "out.json", `{"vulnerable":true}`)

	runMeta := func(runID string) map[string]json.RawMessage {
		raw, _ := json.Marshal(runID)
		return map[string]json.RawMessage{"root_run_id": raw}
	}

	// Hop 1 uses explicit Version: 1 and carries root_run_id only on its establishing Activity.
	// Hop 2 uses omitted Version: 0 and carries root_run_id directly on the Relationship.
	batch1 := []Record{
		{ID: "act-r1-1", Activity: &Activity{Kind: "unpack", Inputs: []provenance.Ref{{Version: 1, Artifact: string(src)}}, Outputs: []provenance.Ref{{Version: 1, Artifact: string(mid)}}, Metadata: runMeta("run-1")}},
		{ID: "rel-r1-1", Relationship: &Relationship{Kind: "derived-from", From: provenance.Ref{Version: 1, Artifact: string(mid)}, To: provenance.Ref{Version: 1, Artifact: string(src)}, Activity: "act-r1-1"}},
		{ID: "act-r1-2", Activity: &Activity{Kind: "analyze", Inputs: []provenance.Ref{{Artifact: string(mid)}}, Outputs: []provenance.Ref{{Artifact: string(out)}}}},
		{ID: "rel-r1-2", Relationship: &Relationship{Kind: "derived-from", From: provenance.Ref{Artifact: string(out)}, To: provenance.Ref{Artifact: string(mid)}, Activity: "act-r1-2", Metadata: runMeta("run-1")}},
	}
	if _, err := f.service.RecordBatch(ctx, batch1); err != nil {
		t.Fatal(err)
	}
	seqAfterRun1, err := f.service.Sequence(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Run 2 produces the same content-addressed `out` artifact via claimed-derived-from only.
	batch2 := []Record{
		{ID: "act-r2", Activity: &Activity{Kind: "put", Inputs: []provenance.Ref{{Version: 1, Artifact: string(src)}}, Outputs: []provenance.Ref{{Version: 1, Artifact: string(out)}}, Metadata: runMeta("run-2")}},
		{ID: "rel-r2", Relationship: &Relationship{Kind: "claimed-derived-from", From: provenance.Ref{Version: 1, Artifact: string(out)}, To: provenance.Ref{Version: 1, Artifact: string(src)}, Activity: "act-r2", Metadata: runMeta("run-2")}},
	}
	if _, err := f.service.RecordBatch(ctx, batch2); err != nil {
		t.Fatal(err)
	}

	// 1. Mixed Version: 0 and Version: 1 endpoints join seamlessly in both directions.
	for _, root := range []provenance.Ref{{Artifact: string(out)}, {Version: 1, Artifact: string(out)}} {
		p, err := f.service.Traverse(ctx, TraversalQuery{Root: root, Metadata: runMeta("run-1")})
		if err != nil || len(p.Edges) != 2 || len(p.Nodes) != 3 {
			t.Fatalf("run-1 Traverse(root=%+v) = nodes:%d edges:%d err:%v", root, len(p.Nodes), len(p.Edges), err)
		}
	}
	incoming, err := f.service.Traverse(ctx, TraversalQuery{Root: provenance.Ref{Artifact: string(src)}, Direction: "incoming", Metadata: runMeta("run-1")})
	if err != nil || len(incoming.Edges) != 2 {
		t.Fatalf("incoming Traverse = %+v, %v", incoming, err)
	}

	// 2. Run-2 cannot free-ride on Run-1's derived-from edge when scoped to root_run_id="run-2" or After=seqAfterRun1!
	r2Strict, err := f.service.Traverse(ctx, TraversalQuery{Root: provenance.Ref{Version: 1, Artifact: string(out)}, Kinds: []string{"derived-from"}, Metadata: runMeta("run-2")})
	if err != nil || len(r2Strict.Edges) != 0 {
		t.Fatalf("run-2 free-rode on run-1 derived-from edge: %+v, %v", r2Strict, err)
	}
	r2After, err := f.service.Traverse(ctx, TraversalQuery{Root: provenance.Ref{Version: 1, Artifact: string(out)}, Kinds: []string{"derived-from"}, After: seqAfterRun1})
	if err != nil || len(r2After.Edges) != 0 {
		t.Fatalf("After=%d leaked pre-run edge: %+v, %v", seqAfterRun1, r2After, err)
	}
	r2Claimed, err := f.service.Traverse(ctx, TraversalQuery{Root: provenance.Ref{Version: 1, Artifact: string(out)}, Kinds: []string{"claimed-derived-from"}, After: seqAfterRun1})
	if err != nil || len(r2Claimed.Edges) != 1 {
		t.Fatalf("After=%d missed run-2 claimed edge: %+v, %v", seqAfterRun1, r2Claimed, err)
	}
	asOfRun1, err := f.service.Traverse(ctx, TraversalQuery{Root: provenance.Ref{Artifact: string(out)}, Kinds: []string{"derived-from", "claimed-derived-from"}, AsOf: seqAfterRun1})
	if err != nil || len(asOfRun1.Edges) != 2 {
		t.Fatalf("AsOf=%d included later run-2 edge: %+v, %v", seqAfterRun1, asOfRun1, err)
	}

	// 3. Reopen root without IndexedMetadata and verify Metadata-scoped traversal still works.
	if err := f.service.Close(); err != nil {
		t.Fatal(err)
	}
	f.service, err = New(f.artifacts, Options{Root: filepath.Clean(f.root)})
	if err != nil {
		t.Fatal(err)
	}
	afterReopen, err := f.service.Traverse(ctx, TraversalQuery{Root: provenance.Ref{Version: 1, Artifact: string(out)}, Metadata: runMeta("run-1")})
	if err != nil || len(afterReopen.Edges) != 2 {
		t.Fatalf("post-reopen Metadata Traverse = %+v, %v", afterReopen, err)
	}
}

func TestTraverseExceeding100kUnrelatedEdgesDoesNotHitGlobalErrLimit(t *testing.T) {
	root := t.TempDir()
	f := setup(t)
	ctx := context.Background()
	if err := f.service.Close(); err != nil {
		t.Fatal(err)
	}
	svc, err := New(f.artifacts, Options{Root: filepath.Join(root, "lin"), Relaxed: true})
	if err != nil {
		t.Fatal(err)
	}
	f.service = svc

	unrelatedA := f.artifact(ctx, "ua.txt", "ua")
	unrelatedB := f.artifact(ctx, "ub.txt", "ub")
	targetSrc := f.artifact(ctx, "tsrc.apk", "tsrc")
	targetOut := f.artifact(ctx, "tout.txt", "tout")

	// Commit 105,000 unrelated derived-from edges in batches of 5,000 (> 100,000 old global scan cap).
	const batches = 21
	const perBatch = 5000
	uFrom := provenance.Ref{Artifact: string(unrelatedB)}
	uTo := provenance.Ref{Artifact: string(unrelatedA)}
	for b := range batches {
		batch := make([]Record, perBatch)
		for i := range perBatch {
			batch[i] = Record{
				ID:           ID(fmt.Sprintf("u-%02d-%04d", b, i)),
				Relationship: &Relationship{Kind: "derived-from", From: uFrom, To: uTo},
			}
		}
		if _, err := f.service.RecordBatch(ctx, batch); err != nil {
			t.Fatalf("batch %d: %v", b, err)
		}
	}

	// Commit 1 edge on our target artifact and verify Traverse succeeds immediately without ErrLimit.
	if _, err := f.service.RecordBatch(ctx, []Record{
		{ID: "target-act", Activity: &Activity{Kind: "decompile", Inputs: []provenance.Ref{{Artifact: string(targetSrc)}}, Outputs: []provenance.Ref{{Artifact: string(targetOut)}}}},
		{ID: "target-rel", Relationship: &Relationship{Kind: "derived-from", From: provenance.Ref{Artifact: string(targetOut)}, To: provenance.Ref{Artifact: string(targetSrc)}, Activity: "target-act"}},
	}); err != nil {
		t.Fatal(err)
	}

	page, err := f.service.Traverse(ctx, TraversalQuery{Root: provenance.Ref{Version: 1, Artifact: string(targetOut)}})
	if err != nil {
		t.Fatalf("Traverse failed under >100k unrelated edges: %v", err)
	}
	if len(page.Edges) != 1 || page.Edges[0].To.Artifact != string(targetSrc) {
		t.Fatalf("unexpected Traverse result: %+v", page)
	}
}
