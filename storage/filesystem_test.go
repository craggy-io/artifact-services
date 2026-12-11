package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func newTestStore(t *testing.T) (*Filesystem, string) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "blobs")
	s, err := NewFilesystem(root)
	if err != nil {
		t.Fatal(err)
	}
	return s, root
}

func readBlob(t *testing.T, s Store, key string) []byte {
	t.Helper()
	r, err := s.Open(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(r)
	if closeErr := r.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func assertNoPending(t *testing.T, root string) {
	t.Helper()
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if strings.HasPrefix(entry.Name(), ".pending-") {
			t.Errorf("temporary file remains: %s", path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRoundTrip(t *testing.T) {
	for _, value := range [][]byte{nil, {0, 1, 255}, bytes.Repeat([]byte("payload"), 10000)} {
		s, root := newTestStore(t)
		if err := s.Put(context.Background(), "abcdef", bytes.NewReader(value)); err != nil {
			t.Fatal(err)
		}
		reopened, err := NewFilesystem(root)
		if err != nil {
			t.Fatal(err)
		}
		if got := readBlob(t, reopened, "abcdef"); !bytes.Equal(got, value) {
			t.Fatal("roundtrip mismatch")
		}
		if exists, err := reopened.Exists(context.Background(), "abcdef"); err != nil || !exists {
			t.Fatalf("exists = %v, %v", exists, err)
		}
		if err := s.Put(context.Background(), "abcdef", strings.NewReader("replacement")); !errors.Is(err, ErrAlreadyExists) {
			t.Fatalf("duplicate: %v", err)
		}
		if got := readBlob(t, s, "abcdef"); !bytes.Equal(got, value) {
			t.Fatal("blob was overwritten")
		}
		assertNoPending(t, root)
	}
}

func TestMissingAndInvalidKeys(t *testing.T) {
	s, _ := newTestStore(t)
	if _, err := s.Open(context.Background(), "aa"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
	if exists, err := s.Exists(context.Background(), "aa"); exists || err != nil {
		t.Fatalf("missing exists: %v, %v", exists, err)
	}
	for _, key := range []string{"", "a", "../aa", "aa/../bb", `aa\bb`, "AA", "gg", "C:aa", "/aa", "aa\x00", "ab cd", "ab\n", "ab\t", "café", "ａｂ", "ab.", "ab:cd", `\\server\share`, strings.Repeat("a", 129)} {
		if err := s.Put(context.Background(), key, strings.NewReader("x")); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("Put(%q): %v", key, err)
		}
		if _, err := s.Open(context.Background(), key); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("Open(%q): %v", key, err)
		}
		if _, err := s.Exists(context.Background(), key); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("Exists(%q): %v", key, err)
		}
	}
}

type failedReader struct{ err error }

func (r failedReader) Read(p []byte) (int, error) { return copy(p, "partial"), r.err }

func TestFailedWriteCleanup(t *testing.T) {
	s, root := newTestStore(t)
	failure := errors.New("source failure")
	if err := s.Put(context.Background(), "ab", failedReader{failure}); !errors.Is(err, failure) {
		t.Fatalf("source error lost: %v", err)
	}
	if exists, err := s.Exists(context.Background(), "ab"); exists || err != nil {
		t.Fatalf("partial published: %v, %v", exists, err)
	}
	assertNoPending(t, root)
	if err := os.Mkdir(filepath.Join(root, "ab", "ab"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(context.Background(), "ab", strings.NewReader("complete")); err == nil {
		t.Fatal("publication unexpectedly succeeded")
	}
	assertNoPending(t, root)
	if _, err := s.Open(context.Background(), "ab"); err == nil || errors.Is(err, ErrNotFound) {
		t.Fatalf("directory Open: %v", err)
	}
	if exists, err := s.Exists(context.Background(), "ab"); exists || err == nil {
		t.Fatalf("directory Exists: %v, %v", exists, err)
	}
}

func TestPendingWriteInvisible(t *testing.T) {
	s, root := newTestStore(t)
	r, w := io.Pipe()
	defer r.Close()
	defer w.Close()
	done := make(chan error, 1)
	go func() { done <- s.Put(context.Background(), "ab", r) }()
	if _, err := w.Write([]byte("first")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Open(context.Background(), "ab"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("pending Open: %v", err)
	}
	if exists, err := s.Exists(context.Background(), "ab"); exists || err != nil {
		t.Fatalf("pending Exists: %v, %v", exists, err)
	}
	if _, err := w.Write([]byte("second")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := string(readBlob(t, s, "ab")); got != "firstsecond" {
		t.Fatalf("got %q", got)
	}
	assertNoPending(t, root)
}

func TestConcurrentPublication(t *testing.T) {
	s, root := newTestStore(t)
	const writers = 16
	stores := make([]*Filesystem, writers)
	for i := range stores {
		var err error
		stores[i], err = NewFilesystem(root)
		if err != nil {
			t.Fatal(err)
		}
	}
	results := make([]error, writers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range writers {
		wg.Go(func() {
			<-start
			results[i] = stores[i].Put(context.Background(), "ff00", bytes.NewReader(bytes.Repeat([]byte{byte(i)}, 65536)))
		})
	}
	close(start)
	wg.Wait()
	winner := -1
	for i, err := range results {
		if err == nil {
			if winner != -1 {
				t.Fatal("multiple winners")
			}
			winner = i
		} else if !errors.Is(err, ErrAlreadyExists) {
			t.Fatalf("writer %d: %v", i, err)
		}
	}
	if winner == -1 {
		t.Fatal("no winner")
	}
	if got := readBlob(t, s, "ff00"); !bytes.Equal(got, bytes.Repeat([]byte{byte(winner)}, 65536)) {
		t.Fatal("incomplete or mixed content")
	}
	assertNoPending(t, root)
}

func TestRootAndFilesystemErrors(t *testing.T) {
	if _, err := NewFilesystem(""); err == nil {
		t.Fatal("empty root accepted")
	}
	s, root := newTestStore(t)
	if err := os.WriteFile(filepath.Join(root, "ab"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewFilesystem(filepath.Join(root, "ab")); err == nil {
		t.Fatal("file root accepted")
	}
	if err := s.Put(context.Background(), "abcd", strings.NewReader("x")); err == nil {
		t.Fatal("invalid shard accepted")
	}
	if err := s.Put(context.Background(), "ff", nil); err == nil {
		t.Fatal("nil source accepted")
	}
	assertNoPending(t, root)
}

// A store reads a blob it does not hold from its bases, a base's own bases
// included, and writes, walks and removes only its own.
func TestAStoreReadsThroughItsBasesAndWritesOnlyItsOwn(t *testing.T) {
	ctx := context.Background()
	oldest, oldestRoot := newTestStore(t)
	base, baseRoot := newTestStore(t)
	keyOld := strings.Repeat("a", 64)
	keyBase := strings.Repeat("b", 64)
	keyOwn := strings.Repeat("c", 64)
	if err := oldest.Put(ctx, keyOld, strings.NewReader("oldest")); err != nil {
		t.Fatal(err)
	}
	if err := base.Put(ctx, keyBase, strings.NewReader("base")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(baseRoot, basesFile), []byte(oldestRoot+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(t.TempDir(), "blobs")
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, basesFile), []byte("# where this store began\n"+baseRoot+"\n\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := NewFilesystem(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, keyOwn, strings.NewReader("own")); err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]string{keyOld: "oldest", keyBase: "base", keyOwn: "own"} {
		if got := string(readBlob(t, s, key)); got != want {
			t.Fatalf("read %s = %q, want %q", key[:4], got, want)
		}
		if ok, err := s.Exists(ctx, key); err != nil || !ok {
			t.Fatalf("exists %s = %v, %v", key[:4], ok, err)
		}
		if info, err := s.Stat(ctx, key); err != nil || info.Size != int64(len(want)) {
			t.Fatalf("stat %s = %+v, %v", key[:4], info, err)
		}
		f, err := s.OpenSeekable(ctx, key)
		if err != nil {
			t.Fatalf("open seekable %s: %v", key[:4], err)
		}
		_ = f.Close()
	}
	if _, err := s.Open(ctx, strings.Repeat("d", 64)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a key nothing holds: %v, want not found", err)
	}
	// Only its own blob is walked, and only its own can be removed.
	var walked []string
	if err := s.Walk(ctx, func(key string, _ Info) error { walked = append(walked, key); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(walked) != 1 || walked[0] != keyOwn {
		t.Fatalf("walked %v, want only its own blob", walked)
	}
	if removed, err := s.Remove(ctx, keyBase, time.Now().Add(time.Hour)); err != nil || removed {
		t.Fatalf("removing a base's blob = %v, %v; want nothing removed", removed, err)
	}
	if got := string(readBlob(t, base, keyBase)); got != "base" {
		t.Fatalf("the base's blob after the remove = %q", got)
	}
	// A blob put here that a base also holds is this store's own from then on.
	if err := s.Put(ctx, keyBase, strings.NewReader("base")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, keyBase[:2], keyBase)); err != nil {
		t.Fatalf("a put of a base's blob wrote nothing here: %v", err)
	}
}

// A base that is not there, or not an absolute path, refuses the store
// rather than leaving it to find blobs missing later.
func TestAStoreWhoseBaseIsMissingIsRefused(t *testing.T) {
	for _, line := range []string{filepath.Join(t.TempDir(), "gone"), "relative/blobs"} {
		root := filepath.Join(t.TempDir(), "blobs")
		if err := os.MkdirAll(root, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, basesFile), []byte(line+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := NewFilesystem(root); err == nil {
			t.Fatalf("a store with base %q opened", line)
		}
	}
}

func TestNewFilesystemWithBasesReadsLegacyAndWritesToPool(t *testing.T) {
	ctx := context.Background()
	snapBlobs, snapRoot := newTestStore(t)
	legacyBlobs, legacyRoot := newTestStore(t)
	keySnap := strings.Repeat("1", 64)
	keyLegacy := strings.Repeat("2", 64)
	keyPool := strings.Repeat("3", 64)
	if err := snapBlobs.Put(ctx, keySnap, strings.NewReader("from-snap")); err != nil {
		t.Fatal(err)
	}
	if err := legacyBlobs.Put(ctx, keyLegacy, strings.NewReader("from-legacy")); err != nil {
		t.Fatal(err)
	}
	// Legacy dir itself has a BASES pointer to snapRoot.
	if err := os.WriteFile(filepath.Join(legacyRoot, basesFile), []byte(snapRoot+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	poolRoot := filepath.Join(t.TempDir(), "pool")
	fs, err := NewFilesystemWithBases(poolRoot, legacyRoot)
	if err != nil {
		t.Fatalf("NewFilesystemWithBases: %v", err)
	}
	if fs.Root() != poolRoot {
		t.Fatalf("Root() = %q, want %q", fs.Root(), poolRoot)
	}
	if err := fs.Put(ctx, keyPool, strings.NewReader("in-pool")); err != nil {
		t.Fatal(err)
	}
	// Reads find pool, direct legacy base, and transitive snap base.
	for k, want := range map[string]string{keyPool: "in-pool", keyLegacy: "from-legacy", keySnap: "from-snap"} {
		if got := string(readBlob(t, fs, k)); got != want {
			t.Fatalf("read %s = %q, want %q", k[:4], got, want)
		}
	}
	// New blob landed in poolRoot, not legacyRoot.
	if _, err := os.Stat(filepath.Join(poolRoot, keyPool[:2], keyPool)); err != nil {
		t.Fatalf("new blob missing from pool: %v", err)
	}
	if _, err := os.Stat(filepath.Join(legacyRoot, keyPool[:2], keyPool)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("new blob unexpectedly written to legacy base: %v", err)
	}
	// Relative or missing extra base is rejected.
	if _, err := NewFilesystemWithBases(poolRoot, "relative/dir"); err == nil {
		t.Fatal("accepted relative extra base")
	}
	if _, err := NewFilesystemWithBases(poolRoot, filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("accepted missing extra base")
	}
}
