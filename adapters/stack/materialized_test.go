package stack_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/craggy-io/artifact-services/adapters/stack"
	"github.com/craggy-io/artifact-services/artifacts"
)

// TestMaxMaterializedArtifactEntries checks the stack passes its whole-manifest
// bound to the artifact service: Get refuses a manifest over the bound and
// returns one the bound admits.
func TestMaxMaterializedArtifactEntries(t *testing.T) {
	ctx := context.Background()
	open := func(t *testing.T, limit int) *stack.Stack {
		t.Helper()
		s, err := stack.Open(stack.Options{Root: t.TempDir(), Relaxed: true, MaxMaterializedArtifactEntries: limit})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	publish := func(t *testing.T, s *stack.Stack, n int) artifacts.ID {
		t.Helper()
		put, err := s.CAS.Put(ctx, strings.NewReader("x"))
		if err != nil {
			t.Fatal(err)
		}
		entries := make([]artifacts.Entry, 0, n)
		for i := 0; i < n; i++ {
			entries = append(entries, artifacts.Entry{Path: fmt.Sprintf("f%03d.txt", i), Content: put.ID, Size: put.Size})
		}
		id, err := s.Artifacts.Publish(ctx, artifacts.Manifest{Version: 1, Entries: entries})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}

	tight := open(t, 2)
	id := publish(t, tight, 3)
	if _, err := tight.Artifacts.Get(ctx, id); !errors.Is(err, artifacts.ErrLimit) {
		t.Fatalf("Get over the bound: got %v, want ErrLimit", err)
	}

	roomy := open(t, 3)
	id = publish(t, roomy, 3)
	man, err := roomy.Artifacts.Get(ctx, id)
	if err != nil {
		t.Fatalf("Get within the bound: %v", err)
	}
	if len(man.Entries) != 3 {
		t.Fatalf("entries = %d, want 3", len(man.Entries))
	}
}
