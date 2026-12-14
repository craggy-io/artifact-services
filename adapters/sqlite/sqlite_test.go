package sqlite_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/craggy-io/artifact-services/adapters/sqlite"
	"github.com/craggy-io/artifact-services/adapters/stack"
	"github.com/craggy-io/artifact-services/adapters/stack/stacktest"
	"github.com/craggy-io/artifact-services/artifacts"
	"github.com/craggy-io/artifact-services/assertions"
	"github.com/craggy-io/artifact-services/backend"
	"github.com/craggy-io/artifact-services/backend/backendtest"
	"github.com/craggy-io/artifact-services/lineage"
	"github.com/craggy-io/artifact-services/objects"
	"github.com/craggy-io/artifact-services/provenance"
	"github.com/craggy-io/artifact-services/storage"
)

func openTestBackend(t *testing.T, dbPath string, opts sqlite.Options) *sqlite.Backend {
	t.Helper()
	b, err := sqlite.Open(context.Background(), dbPath, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func TestConformance(t *testing.T) {
	backendtest.Run(t, func(t *testing.T) backend.Opener {
		dbPath := filepath.Join(t.TempDir(), "journals.db")
		// Return an Opener that opens a fresh Backend handle each time so
		// shared-root conformance exercises independent DB handles on one file.
		return func(ctx context.Context, cfg []byte) (backend.Log, error) {
			b := openTestBackend(t, dbPath, sqlite.Options{
				Relaxed:      true,
				PollInterval: 10 * time.Millisecond,
			})
			return b.Opener("root")(ctx, cfg)
		}
	}, true)
}

func TestTwoHandlesShareOneStack(t *testing.T) {
	stacktest.Run(t, func(t *testing.T) func() (*stack.Stack, error) {
		dir := t.TempDir()
		blobsDir := filepath.Join(dir, "blobs")
		dbPath := filepath.Join(dir, "journals.db")
		var n atomic.Int64
		return func() (*stack.Stack, error) {
			shared, err := storage.NewFilesystem(blobsDir)
			if err != nil {
				return nil, err
			}
			b := openTestBackend(t, dbPath, sqlite.Options{
				Relaxed:      true,
				PollInterval: 10 * time.Millisecond,
			})
			root := filepath.Join(dir, fmt.Sprintf("stack-%d", n.Add(1)))
			return stack.Open(stack.Options{
				Root:     root,
				Blobs:    shared,
				Journals: b.Journals(),
				Relaxed:  true,
			})
		}
	}, true)
}

func TestMigrateIsConcurrentSafe(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "concurrent.db")
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b, err := sqlite.Open(context.Background(), dbPath, sqlite.Options{Relaxed: true})
			if err != nil {
				errs <- err
				return
			}
			errs <- b.Close()
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestReadOnlyBackendRefusesWritesAndSeesLiveCommits(t *testing.T) {
	ctx := context.Background()
	storeDir := t.TempDir()

	// Host opens full read-write stack with indexed "kind" metadata.
	bHost := openTestBackend(t, filepath.Join(storeDir, "journals.db"), sqlite.Options{Relaxed: true})
	hostStack, err := stack.Open(stack.Options{
		Root:             storeDir,
		Journals:         bHost.Journals(),
		ArtifactMetadata: []string{"kind"},
		Relaxed:          true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hostStack.Close() })

	// Plugin opens read-only ArtifactsHandle (auto-detecting IndexedMetadata).
	roHandle, err := sqlite.OpenArtifacts(ctx, storeDir, sqlite.OpenArtifactsOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("OpenArtifacts read-only: %v", err)
	}
	t.Cleanup(func() { _ = roHandle.Close() })

	// Host publishes an artifact while read-only plugin is already open.
	put, err := hostStack.CAS.Put(ctx, strings.NewReader("hello from host"))
	if err != nil {
		t.Fatal(err)
	}
	kindRaw, _ := json.Marshal("web.fetch")
	id, err := hostStack.Artifacts.Publish(ctx, artifacts.Manifest{
		Version:  1,
		Entries:  []artifacts.Entry{{Path: "page.txt", Content: put.ID, Size: put.Size}},
		Metadata: map[string]json.RawMessage{"kind": kindRaw},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Read-only plugin immediately sees host's commit via CatchUp().
	man, err := roHandle.Artifacts.Get(ctx, id)
	if err != nil {
		t.Fatalf("read-only Get failed: %v", err)
	}
	if string(man.Metadata["kind"]) != `"web.fetch"` {
		t.Fatalf("kind metadata = %s, want \"web.fetch\"", man.Metadata["kind"])
	}
	rc, err := roHandle.Artifacts.OpenFile(ctx, id, "page.txt")
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || string(body) != "hello from host" {
		t.Fatalf("OpenFile = %q, %v", body, err)
	}

	// Read-only plugin attempting to publish fails with ErrReadOnly.
	_, pubErr := roHandle.Artifacts.Publish(ctx, artifacts.Manifest{
		Version: 1,
		Entries: []artifacts.Entry{{Path: "x.txt", Content: put.ID, Size: put.Size}},
	})
	if !errors.Is(pubErr, sqlite.ErrReadOnly) {
		t.Fatalf("read-only Publish error = %v, want ErrReadOnly", pubErr)
	}
}

func TestMigrateFileRootsPreservesArtifactsLineageAndAssertions(t *testing.T) {
	ctx := context.Background()
	storeDir := t.TempDir()
	auth := assertions.NewAuthority()
	writer := auth.Credential("test:writer")

	// 1. Create a legacy single-process file-log stack and populate all 3 roots.
	legacy, err := stack.Open(stack.Options{
		Root:             storeDir,
		Authority:        auth,
		ArtifactMetadata: []string{"kind"},
		Relaxed:          true,
	})
	if err != nil {
		t.Fatal(err)
	}
	put1, err := legacy.CAS.Put(ctx, strings.NewReader("input bytes"))
	if err != nil {
		t.Fatal(err)
	}
	put2, err := legacy.CAS.Put(ctx, strings.NewReader("output bytes"))
	if err != nil {
		t.Fatal(err)
	}
	kindRaw, _ := json.Marshal("sample.doc")
	inID, err := legacy.Artifacts.Publish(ctx, artifacts.Manifest{
		Version:  1,
		Entries:  []artifacts.Entry{{Path: "in.txt", Content: put1.ID, Size: put1.Size}},
		Metadata: map[string]json.RawMessage{"kind": kindRaw},
	})
	if err != nil {
		t.Fatal(err)
	}
	outID, err := legacy.Artifacts.Publish(ctx, artifacts.Manifest{
		Version:  1,
		Entries:  []artifacts.Entry{{Path: "out.txt", Content: put2.ID, Size: put2.Size}},
		Metadata: map[string]json.RawMessage{"kind": kindRaw},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.Lineage.RecordBatch(ctx, []lineage.Record{
		{
			ID: "act-1",
			Activity: &lineage.Activity{
				Kind:    "test.xform@1",
				Inputs:  []provenance.Ref{{Version: 1, Artifact: string(inID)}},
				Outputs: []provenance.Ref{{Version: 1, Artifact: string(outID)}},
			},
		},
		{
			ID: "rel-1",
			Relationship: &lineage.Relationship{
				Kind:     "derived-from",
				From:     provenance.Ref{Version: 1, Artifact: string(outID)},
				To:       provenance.Ref{Version: 1, Artifact: string(inID)},
				Activity: "act-1",
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	kid, err := legacy.Assertions.Register(ctx, assertions.Kind{
		Name:    "test.note",
		Version: 1,
		Shape: objects.Shape{
			Type:       "object",
			Properties: map[string]objects.Shape{"msg": {Type: "string"}},
		},
	}, writer)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.Assertions.Record(ctx, assertions.Request{
		ID:      "assert-1",
		Subject: provenance.Ref{Version: 1, Artifact: string(outID)},
		Kind:    kid,
		Value:   json.RawMessage(`{"msg":"migrated ok"}`),
		Writer:  writer,
	}); err != nil {
		t.Fatal(err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}

	// 2. Migrate legacy file roots into journals.db.
	dbPath := filepath.Join(storeDir, "journals.db")
	migrated, err := sqlite.MigrateFileRoots(ctx, dbPath, map[string]string{
		"catalog":    filepath.Join(storeDir, "catalog"),
		"lineage":    filepath.Join(storeDir, "lineage"),
		"assertions": filepath.Join(storeDir, "assertions"),
	})
	if err != nil {
		t.Fatalf("MigrateFileRoots: %v", err)
	}
	if !migrated {
		t.Fatal("expected migration to run")
	}

	// Second call is an idempotent no-op.
	again, err := sqlite.MigrateFileRoots(ctx, dbPath, map[string]string{
		"catalog": filepath.Join(storeDir, "catalog"),
	})
	if err != nil || again {
		t.Fatalf("second MigrateFileRoots = (%v, %v), want (false, nil)", again, err)
	}

	// 3. Reopen using SQLite shared backend and verify every layer.
	b := openTestBackend(t, dbPath, sqlite.Options{Relaxed: true})
	st, err := stack.Open(stack.Options{
		Root:             storeDir,
		Authority:        auth,
		ArtifactMetadata: []string{"kind"},
		Journals:         b.Journals(),
		Relaxed:          true,
	})
	if err != nil {
		t.Fatalf("reopen on sqlite: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	if _, err := st.Artifacts.Category(ctx, inID); err != nil {
		t.Fatalf("inID missing after migration: %v", err)
	}
	if _, err := st.Artifacts.Category(ctx, outID); err != nil {
		t.Fatalf("outID missing after migration: %v", err)
	}
	trav, err := st.Lineage.Traverse(ctx, lineage.TraversalQuery{
		Root:      provenance.Ref{Version: 1, Artifact: string(outID)},
		Direction: "outgoing",
		Kinds:     []string{"derived-from"},
	})
	if err != nil || len(trav.Edges) != 1 || trav.Edges[0].To.Artifact != string(inID) {
		t.Fatalf("migrated lineage traverse = %+v, err=%v", trav, err)
	}
	apage, err := st.Assertions.List(ctx, assertions.Query{Kind: kid})
	if err != nil || len(apage.Assertions) != 1 || string(apage.Assertions[0].Value) != `{"msg":"migrated ok"}` {
		t.Fatalf("migrated assertions = %+v, err=%v", apage.Assertions, err)
	}
}

// TestTwoOSProcessesShareOneStack spawns a real child process executing this
// test binary to verify true cross-process SQLite WAL + CAS interoperability
// on the host OS (including Windows NTFS).
func TestTwoOSProcessesShareOneStack(t *testing.T) {
	if storeDir := os.Getenv("SQLITE_HELPER_STORE_DIR"); storeDir != "" {
		ctx := context.Background()
		h, err := sqlite.OpenArtifacts(ctx, storeDir, sqlite.OpenArtifactsOptions{Relaxed: true})
		if err != nil {
			t.Fatalf("child OpenArtifacts: %v", err)
		}
		defer func() { _ = h.Close() }()

		inID := artifacts.ID(os.Getenv("SQLITE_HELPER_INPUT_ID"))
		rc, err := h.Artifacts.OpenFile(ctx, inID, "from-parent.txt")
		if err != nil {
			t.Fatalf("child OpenFile(%s): %v", inID, err)
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil || string(got) != "parent-payload" {
			t.Fatalf("child read = %q, err=%v", got, err)
		}

		put, err := h.CAS.Put(ctx, strings.NewReader("child-response:"+string(got)))
		if err != nil {
			t.Fatalf("child CAS.Put: %v", err)
		}
		kindRaw, _ := json.Marshal("child.output")
		outID, err := h.Artifacts.Publish(ctx, artifacts.Manifest{
			Version:  1,
			Entries:  []artifacts.Entry{{Path: "child.txt", Content: put.ID, Size: put.Size}},
			Metadata: map[string]json.RawMessage{"kind": kindRaw},
		})
		if err != nil {
			t.Fatalf("child Publish: %v", err)
		}
		if err := os.WriteFile(filepath.Join(storeDir, "child-out-id.txt"), []byte(outID), 0o600); err != nil {
			t.Fatal(err)
		}
		return
	}

	ctx := context.Background()
	storeDir := t.TempDir()
	b := openTestBackend(t, filepath.Join(storeDir, "journals.db"), sqlite.Options{Relaxed: true})
	st, err := stack.Open(stack.Options{
		Root:             storeDir,
		Journals:         b.Journals(),
		ArtifactMetadata: []string{"kind"},
		Relaxed:          true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	put, err := st.CAS.Put(ctx, strings.NewReader("parent-payload"))
	if err != nil {
		t.Fatal(err)
	}
	inID, err := st.Artifacts.Publish(ctx, artifacts.Manifest{
		Version: 1,
		Entries: []artifacts.Entry{{Path: "from-parent.txt", Content: put.ID, Size: put.Size}},
	})
	if err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestTwoOSProcessesShareOneStack$")
	cmd.Env = append(os.Environ(),
		"SQLITE_HELPER_STORE_DIR="+storeDir,
		"SQLITE_HELPER_INPUT_ID="+string(inID),
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("child process failed: %v\n%s", err, out)
	}

	rawOutID, err := os.ReadFile(filepath.Join(storeDir, "child-out-id.txt"))
	if err != nil {
		t.Fatal(err)
	}
	outID := artifacts.ID(strings.TrimSpace(string(rawOutID)))

	// Parent immediately sees child's published artifact without reopening!
	if _, err := st.Artifacts.Category(ctx, outID); err != nil {
		t.Fatalf("parent Category(%s): %v", outID, err)
	}
	rc, err := st.Artifacts.OpenFile(ctx, outID, "child.txt")
	if err != nil {
		t.Fatalf("parent OpenFile(%s): %v", outID, err)
	}
	body, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || string(body) != "child-response:parent-payload" {
		t.Fatalf("parent read child output = %q, err=%v", body, err)
	}
}
