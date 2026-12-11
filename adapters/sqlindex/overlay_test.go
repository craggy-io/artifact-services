package sqlindex_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/craggy-io/artifact-services/adapters/runs"
	"github.com/craggy-io/artifact-services/adapters/sqlindex"
	"github.com/craggy-io/artifact-services/adapters/testkit"
	"github.com/craggy-io/artifact-services/artifacts"
	"github.com/craggy-io/artifact-services/assertions"
	"github.com/craggy-io/artifact-services/provenance"
)

func TestOverlayBaseAndDeltaMatchesFullIndex(t *testing.T) {
	s := testkit.Open(t)
	ctx := s.Ctx
	kind, input := populate(t, s)
	// Add one more live assertion in the base that will later be replaced in the delta.
	if _, err := s.Assertions.Record(ctx, assertions.Request{
		ID:      "n_live",
		Kind:    kind,
		Key:     "k_live",
		Subject: provenance.Ref{Occurrence: "import-1"},
		Value:   json.RawMessage(`{"level":10}`),
		Actor:   "alice",
	}); err != nil {
		t.Fatal(err)
	}

	// Put base DB inside a folder with spaces to verify URI escaping on Windows.
	baseDir := filepath.Join(t.TempDir(), "snap with spaces")
	basePath := filepath.Join(baseDir, "index.sqlite")
	baseIdx, err := sqlindex.Open(sqlindex.Options{Path: basePath, Services: services(s)})
	if err != nil {
		t.Fatal(err)
	}
	if err := baseIdx.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := baseIdx.Close(); err != nil {
		t.Fatal(err)
	}
	// Clean close must have checkpointed & truncated WAL.
	if info, err := os.Stat(basePath + "-wal"); err == nil && info.Size() != 0 {
		t.Fatalf("base WAL not truncated on Close: size=%d", info.Size())
	}

	// Create delta DB pointing at base via .bases file.
	deltaDir := filepath.Join(t.TempDir(), "trial delta")
	if err := os.MkdirAll(deltaDir, 0o755); err != nil {
		t.Fatal(err)
	}
	deltaPath := filepath.Join(deltaDir, "index.sqlite")
	if err := os.WriteFile(deltaPath+sqlindex.BasesSuffix, []byte("# snapshot base\n"+basePath+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	deltaIdx := open(t, s, deltaPath)
	if err := deltaIdx.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Before any new writes, delta sees every base row without copying into main.
	if got := one[int](t, deltaIdx, `SELECT count(*) FROM occurrences`); got != 3 {
		t.Fatalf("delta occurrences before new writes = %d, want 3", got)
	}
	if got := one[int](t, deltaIdx, `SELECT count(*) FROM main.tree_entries`); got != 0 {
		t.Fatalf("main.tree_entries = %d, want 0 (base rows must not be copied)", got)
	}

	// Now perform new writes: new artifact, retract base assertion n2, replace base assertion n_live.
	extra := s.File("delta/extra.txt", "extra-content")
	if _, err := s.Artifacts.RecordOccurrence(ctx, artifacts.OccurrenceRequest{
		ID:       "import-delta",
		Artifact: extra,
		Name:     "extra.txt",
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Assertions.Retract(ctx, assertions.Retraction{Assertion: "n2"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Assertions.Record(ctx, assertions.Request{
		ID:       "n_live_v2",
		Kind:     kind,
		Key:      "k_live",
		Replaces: "n_live",
		Subject:  provenance.Ref{Occurrence: "import-delta"},
		Value:    json.RawMessage(`{"level":20}`),
		Actor:    "bob",
	}); err != nil {
		t.Fatal(err)
	}
	sess := s.Session("bob")
	if _, err := sess.Run(ctx, runs.Job{
		ID:     "r2",
		Code:   runs.Code{Kind: "b", Name: "delta-job"},
		Inputs: []provenance.Ref{{Artifact: string(input)}, {Artifact: string(extra)}},
	}, func(ctx context.Context, r *runs.Run) error {
		return r.Blob(ctx, "delta-out", strings.NewReader("delta-output"), 0o644)
	}); err != nil {
		t.Fatal(err)
	}
	if err := sess.End(ctx, nil); err != nil {
		t.Fatal(err)
	}

	if err := deltaIdx.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Verify base assertions were updated via copy-on-update in delta without modifying base.
	if got := one[int](t, deltaIdx, `SELECT retracted FROM assertions WHERE id = 'n2'`); got != 1 {
		t.Fatalf("n2 retracted = %d, want 1", got)
	}
	if got := one[int](t, deltaIdx, `SELECT current FROM assertions WHERE id = 'n2'`); got != 0 {
		t.Fatalf("n2 current = %d, want 0", got)
	}
	if got := one[int](t, deltaIdx, `SELECT current FROM assertions WHERE id = 'n_live'`); got != 0 {
		t.Fatalf("n_live current = %d, want 0", got)
	}
	if got := one[string](t, deltaIdx, `SELECT ended_by FROM assertions WHERE id = 'n_live'`); got != "n_live_v2" {
		t.Fatalf("n_live ended_by = %q, want n_live_v2", got)
	}
	if got := one[string](t, deltaIdx, `SELECT id FROM assertions WHERE kind = ? AND key = 'k_live' AND current = 1`, string(kind)); got != "n_live_v2" {
		t.Fatalf("current k_live = %q, want n_live_v2", got)
	}
	// Base tree_entries still not copied into main.
	if got := one[int](t, deltaIdx, `SELECT count(*) FROM main.tree_entries WHERE artifact = ?`, string(input)); got != 0 {
		t.Fatalf("base artifact tree_entries copied into main: %d", got)
	}

	// Build a fresh full standalone index on the final stack and verify 100% table equivalence.
	fullIdx := open(t, s, filepath.Join(t.TempDir(), "full.sqlite"))
	if err := fullIdx.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	gotDump := dump(t, deltaIdx)
	wantDump := dump(t, fullIdx)
	if !reflect.DeepEqual(gotDump, wantDump) {
		for tbl := range wantDump {
			if !reflect.DeepEqual(gotDump[tbl], wantDump[tbl]) {
				t.Errorf("table %s mismatch:\n got: %+v\nwant: %+v", tbl, gotDump[tbl], wantDump[tbl])
			}
		}
	}
}

func TestOverlayChainedBasesAndExport(t *testing.T) {
	s := testkit.Open(t)
	ctx := s.Ctx
	kind, _ := populate(t, s)

	// Gen 0 (grandparent)
	gpPath := filepath.Join(t.TempDir(), "gp.sqlite")
	gp := open(t, s, gpPath)
	if err := gp.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := gp.Close(); err != nil {
		t.Fatal(err)
	}

	// Gen 1 (parent) writes new occurrence + assertion on top of gp.
	art1 := s.File("gen1/a.txt", "gen1")
	if _, err := s.Artifacts.RecordOccurrence(ctx, artifacts.OccurrenceRequest{ID: "occ-gen1", Artifact: art1, Name: "a.txt"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Assertions.Record(ctx, assertions.Request{
		ID: "a-gen1", Kind: kind, Key: "g1", Subject: provenance.Ref{Occurrence: "occ-gen1"}, Value: json.RawMessage(`{"level":1}`),
	}); err != nil {
		t.Fatal(err)
	}
	parentPath := filepath.Join(t.TempDir(), "parent.sqlite")
	if err := os.WriteFile(parentPath+sqlindex.BasesSuffix, []byte(gpPath+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	parent := open(t, s, parentPath)
	if err := parent.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := parent.Close(); err != nil {
		t.Fatal(err)
	}

	// Gen 2 (child) retracts grandparent assertion n2 and replaces parent assertion a-gen1.
	if err := s.Assertions.Retract(ctx, assertions.Retraction{Assertion: "n2"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Assertions.Record(ctx, assertions.Request{
		ID: "a-gen2", Kind: kind, Key: "g1", Replaces: "a-gen1", Subject: provenance.Ref{Occurrence: "occ-gen1"}, Value: json.RawMessage(`{"level":2}`),
	}); err != nil {
		t.Fatal(err)
	}
	childPath := filepath.Join(t.TempDir(), "child.sqlite")
	if err := os.WriteFile(childPath+sqlindex.BasesSuffix, []byte(parentPath+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	child := open(t, s, childPath)
	if err := child.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	full := open(t, s, filepath.Join(t.TempDir(), "full.sqlite"))
	if err := full.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	wantDump := dump(t, full)
	if !reflect.DeepEqual(dump(t, child), wantDump) {
		t.Fatalf("chained overlay mismatch:\n got: %+v\nwant: %+v", dump(t, child), wantDump)
	}

	// Export must produce a complete standalone database with zero base dependencies.
	exportPath := filepath.Join(t.TempDir(), "exported.sqlite")
	if err := child.Export(ctx, exportPath); err != nil {
		t.Fatalf("Export: %v", err)
	}
	exported := open(t, s, exportPath)
	if !reflect.DeepEqual(dump(t, exported), wantDump) {
		t.Fatalf("exported standalone DB mismatch:\n got: %+v\nwant: %+v", dump(t, exported), wantDump)
	}

	// PublishSnapshot must also work cleanly from an overlay index.
	snap, err := child.PublishSnapshot(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("PublishSnapshot: %v", err)
	}
	if snap.Artifact == "" || snap.Positions["assertions"] == 0 {
		t.Fatalf("unexpected PublishSnapshot result: %+v", snap)
	}
}

func TestOverlayRebuildDropsBasesAndRebuildsStandalone(t *testing.T) {
	s := testkit.Open(t)
	ctx := s.Ctx
	populate(t, s)

	basePath := filepath.Join(t.TempDir(), "base.sqlite")
	baseIdx := open(t, s, basePath)
	if err := baseIdx.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := baseIdx.Close(); err != nil {
		t.Fatal(err)
	}

	deltaPath := filepath.Join(t.TempDir(), "delta.sqlite")
	if err := os.WriteFile(deltaPath+sqlindex.BasesSuffix, []byte(basePath+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	deltaIdx, err := sqlindex.Open(sqlindex.Options{Path: deltaPath, Services: services(s)})
	if err != nil {
		t.Fatal(err)
	}
	if err := deltaIdx.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	before := dump(t, deltaIdx)

	if err := deltaIdx.Rebuild(ctx); err != nil {
		t.Fatalf("Rebuild: %v", err)
	}
	if _, err := os.Stat(deltaPath + sqlindex.BasesSuffix); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf(".bases file still present after Rebuild: %v", err)
	}
	if err := deltaIdx.Close(); err != nil {
		t.Fatal(err)
	}
	// Removing base must not affect the rebuilt standalone index.
	if err := os.Remove(basePath); err != nil {
		t.Fatal(err)
	}
	reopened := open(t, s, deltaPath)
	if !reflect.DeepEqual(dump(t, reopened), before) {
		t.Fatalf("rebuilt standalone index differs from overlay dump")
	}
}

func TestOverlayErrorsAndReadOnlyEnforcement(t *testing.T) {
	s := testkit.Open(t)
	ctx := s.Ctx
	populate(t, s)

	// Missing base returns ErrBaseMissing.
	pMissing := filepath.Join(t.TempDir(), "missing.sqlite")
	if err := os.WriteFile(pMissing+sqlindex.BasesSuffix, []byte(filepath.Join(t.TempDir(), "nope.sqlite")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlindex.Open(sqlindex.Options{Path: pMissing, Services: services(s)}); !errors.Is(err, sqlindex.ErrBaseMissing) {
		t.Fatalf("missing base err = %v, want ErrBaseMissing", err)
	}

	// Relative base returns ErrBaseMissing.
	pRel := filepath.Join(t.TempDir(), "rel.sqlite")
	if err := os.WriteFile(pRel+sqlindex.BasesSuffix, []byte("relative/base.sqlite\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlindex.Open(sqlindex.Options{Path: pRel, Services: services(s)}); !errors.Is(err, sqlindex.ErrBaseMissing) {
		t.Fatalf("relative base err = %v, want ErrBaseMissing", err)
	}

	// Base with wrong schema version returns ErrSchemaVersion.
	badBase := filepath.Join(t.TempDir(), "badbase.sqlite")
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(badBase))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(fmt.Sprintf("PRAGMA user_version = %d", sqlindex.SchemaVersion+1)); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	pBadVer := filepath.Join(t.TempDir(), "badver.sqlite")
	if err := os.WriteFile(pBadVer+sqlindex.BasesSuffix, []byte(badBase+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlindex.Open(sqlindex.Options{Path: pBadVer, Services: services(s)}); !errors.Is(err, sqlindex.ErrSchemaVersion) {
		t.Fatalf("bad base schema err = %v, want ErrSchemaVersion", err)
	}

	// Read-only enforcement still applies on overlay read connections.
	basePath := filepath.Join(t.TempDir(), "okbase.sqlite")
	b := open(t, s, basePath)
	if err := b.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	overlayPath := filepath.Join(t.TempDir(), "okoverlay.sqlite")
	ov := open(t, s, overlayPath)
	_ = ov.Close()
	ov, err = sqlindex.Open(sqlindex.Options{Path: overlayPath, Bases: []string{basePath}, Services: services(s)})
	if err != nil {
		t.Fatal(err)
	}
	defer ov.Close()
	for _, stmt := range []string{
		`DELETE FROM occurrences`,
		`ATTACH DATABASE ':memory:' AS hack`,
		`SELECT 1; DROP TABLE occurrences`,
	} {
		if _, err := ov.Query(ctx, stmt); !errors.Is(err, sqlindex.ErrReadOnly) {
			t.Fatalf("%q: err = %v, want ErrReadOnly", stmt, err)
		}
	}
}

func TestOverlayConcurrentReadersShareOneBase(t *testing.T) {
	s := testkit.Open(t)
	ctx := s.Ctx
	populate(t, s)

	basePath := filepath.Join(t.TempDir(), "shared-base.sqlite")
	baseIdx := open(t, s, basePath)
	if err := baseIdx.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := baseIdx.Close(); err != nil {
		t.Fatal(err)
	}

	const nOverlays = 6
	overlays := make([]*sqlindex.Index, nOverlays)
	for i := range nOverlays {
		p := filepath.Join(t.TempDir(), fmt.Sprintf("trial-%d.sqlite", i))
		if err := os.WriteFile(p+sqlindex.BasesSuffix, []byte(basePath+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		overlays[i] = open(t, s, p)
	}

	var wg sync.WaitGroup
	errs := make(chan error, nOverlays*4)
	for i := range nOverlays {
		idx := overlays[i]
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 20 {
					res, err := idx.Query(ctx, `SELECT count(*) FROM occurrences`)
					if err != nil {
						errs <- err
						return
					}
					if len(res.Rows) != 1 {
						errs <- fmt.Errorf("unexpected rows: %+v", res.Rows)
						return
					}
				}
			}()
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
