// Package sqlite is a local multi-process shared journal backend over SQLite
// WAL: any number of processes on the same machine can open and serve one
// artifact-services stack concurrently without exclusive file leases.
//
// It is a separate Go module so the core artifact-services module keeps zero
// external dependencies. The driver is pure-Go modernc.org/sqlite (no C
// compiler required).
//
// Each commit runs inside a BEGIN IMMEDIATE transaction that serialises
// sequence assignment across processes; readers run concurrently under WAL
// mode and catch their in-memory indexes up to the latest committed sequence
// before answering any read. See docs/durability.md in the artifact-services
// module.
package sqlite

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"

	"github.com/craggy-io/artifact-services/artifacts"
	"github.com/craggy-io/artifact-services/backend"
	"github.com/craggy-io/artifact-services/cas"
	"github.com/craggy-io/artifact-services/storage"
)

// ErrReadOnly reports an attempted write against a ReadOnly SQLite backend.
var ErrReadOnly = errors.New("sqlite: backend opened read-only")

const (
	driverName          = "sqlite"
	scanBatch           = 512
	defaultBusyTimeout  = 10 * time.Second
	defaultPollInterval = 50 * time.Millisecond

	// Legacy file-log format constants for MigrateFileRoots (ASJOURNAL1).
	legacyFormat       = "ASJOURNAL1\n"
	legacyFrameHeader  = 8
	legacyMaxFrameSize = (8 << 20) + 4096
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

const schema = `
CREATE TABLE IF NOT EXISTS artifact_journal_roots (
	root   TEXT PRIMARY KEY,
	config BLOB NOT NULL,
	latest INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS artifact_journal_entries (
	root     TEXT NOT NULL REFERENCES artifact_journal_roots (root),
	sequence INTEGER NOT NULL,
	key      TEXT NOT NULL,
	data     BLOB NOT NULL,
	PRIMARY KEY (root, sequence),
	UNIQUE (root, key)
);`

// Options configures Open. The zero value opens a writable, WAL-mode,
// full-sync SQLite journal database safe for multi-process access.
type Options struct {
	// Prefix namespaces root names so several stacks can share one database;
	// roots are stored as Prefix + name.
	Prefix string
	// ReadOnly opens the database with mode=ro and query_only=1. The file must
	// already exist. Append returns ErrReadOnly.
	ReadOnly bool
	// Relaxed uses PRAGMA synchronous=NORMAL instead of FULL (faster in tests;
	// commits survive process death but not OS power loss).
	Relaxed bool
	// BusyTimeout bounds how long SQLite waits on another process's write lock.
	// Zero defaults to 10s.
	BusyTimeout time.Duration
	// PollInterval controls how often active Watch hooks check for commits made
	// by other OS processes. Zero defaults to 50ms. No goroutine runs unless at
	// least one Watch hook is registered.
	PollInterval time.Duration
}

// Backend opens shared journal roots stored in one local SQLite WAL database.
// It is safe for concurrent use across goroutines and across OS processes.
type Backend struct {
	path         string
	options      Options
	busyTimeout  time.Duration
	pollInterval time.Duration

	writeMu sync.Mutex // serializes in-process writes before hitting SQLite's writer pool
	writer  *sql.DB    // nil when ReadOnly
	reader  *sql.DB

	mu       sync.Mutex
	closed   bool
	watchers map[string]map[*watcher]struct{}
	pollStop context.CancelFunc
	pollDone chan struct{}
}

type watcher struct {
	owner *log
	hook  func()
	seen  uint64
}

// Open opens (or creates, unless Options.ReadOnly is set) the SQLite WAL
// journal database at path and ensures its schema exists. Parent directories
// are created automatically when writable.
func Open(ctx context.Context, path string, o Options) (*Backend, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("sqlite: empty path")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("sqlite: resolve path %s: %w", path, err)
	}
	busy := o.BusyTimeout
	if busy <= 0 {
		busy = defaultBusyTimeout
	}
	poll := o.PollInterval
	if poll <= 0 {
		poll = defaultPollInterval
	}

	if o.ReadOnly {
		if _, err := os.Stat(abs); err != nil {
			return nil, fmt.Errorf("sqlite: stat %s: %w", abs, err)
		}
		reader, err := openDB(ctx, abs, true, o.Relaxed, busy, 4)
		if err != nil {
			return nil, err
		}
		return &Backend{
			path:         abs,
			options:      o,
			busyTimeout:  busy,
			pollInterval: poll,
			reader:       reader,
			watchers:     map[string]map[*watcher]struct{}{},
		}, nil
	}

	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return nil, fmt.Errorf("sqlite: mkdir %s: %w", filepath.Dir(abs), err)
	}
	writer, err := openDB(ctx, abs, false, o.Relaxed, busy, 1)
	if err != nil {
		return nil, err
	}
	if err := migrate(ctx, writer, busy); err != nil {
		return nil, errors.Join(fmt.Errorf("sqlite: migrate %s: %w", abs, err), writer.Close())
	}
	reader, err := openDB(ctx, abs, true, o.Relaxed, busy, 4)
	if err != nil {
		return nil, errors.Join(err, writer.Close())
	}
	return &Backend{
		path:         abs,
		options:      o,
		busyTimeout:  busy,
		pollInterval: poll,
		writer:       writer,
		reader:       reader,
		watchers:     map[string]map[*watcher]struct{}{},
	}, nil
}

func openDB(ctx context.Context, absPath string, readOnly, relaxed bool, busy time.Duration, maxConns int) (*sql.DB, error) {
	dsn := buildDSN(absPath, readOnly, relaxed, busy)
	db, err := sql.Open(driverName, dsn)
	if err != nil {
		return nil, fmt.Errorf("sqlite: open %s: %w", absPath, err)
	}
	db.SetMaxOpenConns(maxConns)
	db.SetMaxIdleConns(maxConns)
	db.SetConnMaxIdleTime(0)
	db.SetConnMaxLifetime(0)

	err = retryBusy(ctx, busy, func() error {
		if err := db.PingContext(ctx); err != nil {
			return err
		}
		if readOnly {
			return nil
		}
		var mode string
		if err := db.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
			return err
		}
		if !strings.EqualFold(mode, "wal") {
			return fmt.Errorf("journal mode is %q, not WAL", mode)
		}
		return nil
	})
	if err != nil {
		return nil, errors.Join(fmt.Errorf("sqlite: open %s: %w", absPath, err), db.Close())
	}
	return db, nil
}

func buildDSN(absPath string, readOnly, relaxed bool, busy time.Duration) string {
	q := url.Values{}
	q.Add("_pragma", "busy_timeout("+strconv.FormatInt(busy.Milliseconds(), 10)+")")
	if readOnly {
		q.Set("mode", "ro")
		q.Add("_pragma", "query_only(1)")
	} else {
		q.Set("mode", "rwc")
		q.Add("_pragma", "journal_mode(WAL)")
		syncMode := "FULL"
		if relaxed {
			syncMode = "NORMAL"
		}
		q.Add("_pragma", "synchronous("+syncMode+")")
		q.Add("_pragma", "foreign_keys(1)")
		q.Set("_txlock", "immediate")
	}
	return "file:" + escapeSQLitePath(absPath) + "?" + q.Encode()
}

// escapeSQLitePath percent-escapes %, ?, # and prepends a leading slash on
// Windows drive paths (file:/C:/dir/journals.db) per SQLite URI rules.
func escapeSQLitePath(path string) string {
	p := filepath.ToSlash(path)
	if vol := filepath.VolumeName(path); vol != "" && !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	var b strings.Builder
	b.Grow(len(p))
	for i := 0; i < len(p); i++ {
		switch c := p[i]; c {
		case '%', '?', '#':
			fmt.Fprintf(&b, "%%%02X", c)
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

func migrate(ctx context.Context, db *sql.DB, busy time.Duration) error {
	return retryBusy(ctx, busy, func() error {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.ExecContext(ctx, schema); err != nil {
			return err
		}
		return tx.Commit()
	})
}

func isBusyError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "sqlite_busy") ||
		strings.Contains(msg, "database is locked") ||
		strings.Contains(msg, "database table is locked") ||
		strings.Contains(msg, "sqlite_locked")
}

func retryBusy(ctx context.Context, budget time.Duration, fn func() error) error {
	if budget <= 0 {
		budget = defaultBusyTimeout
	}
	deadline := time.Now().Add(budget)
	delay := 2 * time.Millisecond
	for {
		err := fn()
		if err == nil || !isBusyError(err) {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if time.Now().After(deadline) {
			return err
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		delay = min(delay*2, 50*time.Millisecond)
	}
}

// Journals returns one backend.Opener per stack journal root ("catalog",
// "lineage", "assertions"), suitable for stack.Options.Journals.
func (b *Backend) Journals() backend.Journals {
	return func(name string) backend.Opener { return b.Opener(name) }
}

// RootConfig returns the canonical persisted config bytes for named root, or
// (nil, false, nil) if the root has not been initialized yet.
func (b *Backend) RootConfig(ctx context.Context, name string) ([]byte, bool, error) {
	if b.isClosed() {
		return nil, false, backend.ErrClosed
	}
	root := b.options.Prefix + name
	var cfg []byte
	var found bool
	err := retryBusy(ctx, b.busyTimeout, func() error {
		err := b.reader.QueryRowContext(ctx, `SELECT config FROM artifact_journal_roots WHERE root = ?`, root).Scan(&cfg)
		if errors.Is(err, sql.ErrNoRows) {
			found = false
			return nil
		}
		if err != nil {
			return err
		}
		found = true
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	if !found {
		return nil, false, nil
	}
	return append([]byte(nil), cfg...), true, nil
}

// Opener opens one named journal root inside this SQLite database.
func (b *Backend) Opener(name string) backend.Opener {
	root := b.options.Prefix + name
	return func(ctx context.Context, config []byte) (backend.Log, error) {
		if root == "" {
			return nil, errors.New("sqlite: empty root name")
		}
		if b.isClosed() {
			return nil, backend.ErrClosed
		}
		if b.options.ReadOnly {
			bound, ok, err := b.RootConfig(ctx, name)
			if err != nil {
				return nil, err
			}
			if ok && !bytes.Equal(bound, config) {
				return nil, fmt.Errorf("%w: root %s", backend.ErrConfig, root)
			}
			return &log{backend: b, root: root, closed: make(chan struct{})}, nil
		}

		var bound []byte
		err := retryBusy(ctx, b.busyTimeout, func() error {
			b.writeMu.Lock()
			defer b.writeMu.Unlock()
			tx, err := b.writer.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback() }()
			if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO artifact_journal_roots (root, config) VALUES (?, ?)`, root, config); err != nil {
				return err
			}
			if err := tx.QueryRowContext(ctx, `SELECT config FROM artifact_journal_roots WHERE root = ?`, root).Scan(&bound); err != nil {
				return err
			}
			return tx.Commit()
		})
		if err != nil {
			return nil, err
		}
		if !bytes.Equal(bound, config) {
			return nil, fmt.Errorf("%w: root %s", backend.ErrConfig, root)
		}
		return &log{backend: b, root: root, closed: make(chan struct{})}, nil
	}
}

func (b *Backend) isClosed() bool {
	b.mu.Lock()
	closed := b.closed
	b.mu.Unlock()
	return closed
}

// Close stops any active watch poller and closes the underlying SQLite
// connection pools. Close every stack using the backend first.
func (b *Backend) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	stop, done := b.pollStop, b.pollDone
	b.pollStop, b.pollDone = nil, nil
	b.watchers = map[string]map[*watcher]struct{}{}
	b.mu.Unlock()

	if stop != nil {
		stop()
		<-done
	}
	var err error
	if b.reader != nil {
		err = errors.Join(err, b.reader.Close())
	}
	if b.writer != nil {
		err = errors.Join(err, b.writer.Close())
	}
	return err
}

func (b *Backend) watch(owner *log, root string, hook func()) func() {
	seen, _ := owner.Latest(context.Background())
	w := &watcher{owner: owner, hook: hook, seen: seen}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return func() {}
	}
	if b.watchers[root] == nil {
		b.watchers[root] = map[*watcher]struct{}{}
	}
	b.watchers[root][w] = struct{}{}
	if b.pollStop == nil {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		b.pollStop, b.pollDone = cancel, done
		go b.pollLoop(ctx, done)
	}
	b.mu.Unlock()

	return func() {
		b.mu.Lock()
		delete(b.watchers[root], w)
		if len(b.watchers[root]) == 0 {
			delete(b.watchers, root)
		}
		var stop context.CancelFunc
		var done chan struct{}
		if len(b.watchers) == 0 && b.pollStop != nil {
			stop, done = b.pollStop, b.pollDone
			b.pollStop, b.pollDone = nil, nil
		}
		b.mu.Unlock()
		if stop != nil {
			stop()
			<-done
		}
	}
}

// wakeLocal notifies other watchers in this process immediately after a local
// commit without waiting for the cross-process poll tick.
func (b *Backend) wakeLocal(root string, committer *log, seq uint64) {
	b.mu.Lock()
	var hooks []func()
	for w := range b.watchers[root] {
		if w.owner == committer {
			if seq > w.seen {
				w.seen = seq
			}
			continue
		}
		if seq > w.seen {
			w.seen = seq
			hooks = append(hooks, w.hook)
		}
	}
	b.mu.Unlock()
	for _, h := range hooks {
		go h()
	}
}

func (b *Backend) pollLoop(ctx context.Context, done chan struct{}) {
	defer close(done)
	ticker := time.NewTicker(b.pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			b.pollOnce(ctx)
		}
	}
}

func (b *Backend) pollOnce(ctx context.Context) {
	rows, err := b.reader.QueryContext(ctx, `SELECT root, latest FROM artifact_journal_roots`)
	if err != nil {
		return
	}
	latestByRoot := map[string]uint64{}
	for rows.Next() {
		var root string
		var latest int64
		if err := rows.Scan(&root, &latest); err == nil && latest > 0 {
			latestByRoot[root] = uint64(latest)
		}
	}
	_ = rows.Close()

	b.mu.Lock()
	var hooks []func()
	for root, set := range b.watchers {
		seq := latestByRoot[root]
		if seq == 0 {
			continue
		}
		for w := range set {
			if seq > w.seen {
				w.seen = seq
				hooks = append(hooks, w.hook)
			}
		}
	}
	b.mu.Unlock()
	for _, h := range hooks {
		go h()
	}
}

// log is one named journal root.
type log struct {
	backend *Backend
	root    string
	once    sync.Once
	closed  chan struct{}
}

var _ backend.Log = (*log)(nil)

type querier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

type txKey struct{ log *log }

func (l *log) q(ctx context.Context) querier {
	if tx, ok := ctx.Value(txKey{l}).(*sql.Tx); ok {
		return tx
	}
	return l.backend.reader
}

func (l *log) inTx(ctx context.Context) bool {
	_, ok := ctx.Value(txKey{l}).(*sql.Tx)
	return ok
}

func (l *log) isClosed() bool {
	select {
	case <-l.closed:
		return true
	default:
		return l.backend.isClosed()
	}
}

func (l *log) Latest(ctx context.Context) (uint64, error) {
	if l.isClosed() {
		return 0, backend.ErrClosed
	}
	var latest int64
	run := func() error {
		err := l.q(ctx).QueryRowContext(ctx, `SELECT latest FROM artifact_journal_roots WHERE root = ?`, l.root).Scan(&latest)
		if errors.Is(err, sql.ErrNoRows) {
			latest = 0
			return nil
		}
		return err
	}
	var err error
	if l.inTx(ctx) {
		err = run()
	} else {
		err = retryBusy(ctx, l.backend.busyTimeout, run)
	}
	if err != nil {
		return 0, err
	}
	return uint64(latest), nil
}

func (l *log) Get(ctx context.Context, key string) (backend.Entry, bool, error) {
	if l.isClosed() {
		return backend.Entry{}, false, backend.ErrClosed
	}
	var (
		e     backend.Entry
		found bool
	)
	run := func() error {
		var sequence int64
		var data []byte
		err := l.q(ctx).QueryRowContext(ctx, `SELECT sequence, data FROM artifact_journal_entries WHERE root = ? AND key = ?`, l.root, key).Scan(&sequence, &data)
		if errors.Is(err, sql.ErrNoRows) {
			found = false
			return nil
		}
		if err != nil {
			return err
		}
		e = backend.Entry{
			Sequence: uint64(sequence),
			Key:      key,
			Data:     append([]byte(nil), data...),
		}
		found = true
		return nil
	}
	var err error
	if l.inTx(ctx) {
		err = run()
	} else {
		err = retryBusy(ctx, l.backend.busyTimeout, run)
	}
	if err != nil {
		return backend.Entry{}, false, err
	}
	return e, found, nil
}

func (l *log) At(ctx context.Context, sequence uint64) (backend.Entry, error) {
	if l.isClosed() {
		return backend.Entry{}, backend.ErrClosed
	}
	var e backend.Entry
	run := func() error {
		var key string
		var data []byte
		err := l.q(ctx).QueryRowContext(ctx, `SELECT key, data FROM artifact_journal_entries WHERE root = ? AND sequence = ?`, l.root, int64(sequence)).Scan(&key, &data)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: no sequence %d", backend.ErrCorrupt, sequence)
		}
		if err != nil {
			return err
		}
		e = backend.Entry{
			Sequence: sequence,
			Key:      key,
			Data:     append([]byte(nil), data...),
		}
		return nil
	}
	var err error
	if l.inTx(ctx) {
		err = run()
	} else {
		err = retryBusy(ctx, l.backend.busyTimeout, run)
	}
	return e, err
}

// Scan reads in batches and closes each result set before invoking visit, so a
// visitor running inside Append's prepare transaction may safely query the log.
func (l *log) Scan(ctx context.Context, after, until uint64, visit func(backend.Entry) error) error {
	if l.isClosed() {
		return backend.ErrClosed
	}
	for after < until {
		var batch []backend.Entry
		fetch := func() error {
			batch = batch[:0]
			rows, err := l.q(ctx).QueryContext(ctx, `SELECT sequence, key, data FROM artifact_journal_entries
				WHERE root = ? AND sequence > ? AND sequence <= ? ORDER BY sequence LIMIT ?`,
				l.root, int64(after), int64(until), scanBatch)
			if err != nil {
				return err
			}
			defer func() { _ = rows.Close() }()
			for rows.Next() {
				var seq int64
				var key string
				var data []byte
				if err := rows.Scan(&seq, &key, &data); err != nil {
					return err
				}
				batch = append(batch, backend.Entry{
					Sequence: uint64(seq),
					Key:      key,
					Data:     append([]byte(nil), data...),
				})
			}
			return rows.Err()
		}
		var err error
		if l.inTx(ctx) {
			err = fetch()
		} else {
			err = retryBusy(ctx, l.backend.busyTimeout, fetch)
		}
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			return fmt.Errorf("%w: sequences %d..%d missing", backend.ErrCorrupt, after+1, until)
		}
		for _, e := range batch {
			if err := ctx.Err(); err != nil {
				return err
			}
			if e.Sequence != after+1 {
				return fmt.Errorf("%w: sequence %d at position %d", backend.ErrCorrupt, e.Sequence, after+1)
			}
			if err := visit(e); err != nil {
				return err
			}
			after = e.Sequence
		}
	}
	return nil
}

func (l *log) Append(ctx context.Context, key string, data []byte, prepare func(context.Context, uint64) error) (backend.Entry, bool, error) {
	if l.isClosed() {
		return backend.Entry{}, false, backend.ErrClosed
	}
	if l.backend.options.ReadOnly || l.backend.writer == nil {
		return backend.Entry{}, false, ErrReadOnly
	}
	var (
		out      backend.Entry
		existing bool
	)
	err := retryBusy(ctx, l.backend.busyTimeout, func() error {
		l.backend.writeMu.Lock()
		defer l.backend.writeMu.Unlock()
		if l.isClosed() {
			return backend.ErrClosed
		}
		tx, err := l.backend.writer.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		var latest int64
		if err := tx.QueryRowContext(ctx, `SELECT latest FROM artifact_journal_roots WHERE root = ?`, l.root).Scan(&latest); err != nil {
			return err
		}
		inTx := context.WithValue(ctx, txKey{l}, tx)
		if found, ok, err := l.Get(inTx, key); err != nil {
			return err
		} else if ok {
			out, existing = found, true
			return nil
		}
		if prepare != nil {
			if err := prepare(inTx, uint64(latest)); err != nil {
				return err
			}
		}
		e := backend.Entry{
			Sequence: uint64(latest) + 1,
			Key:      key,
			Data:     append([]byte(nil), data...),
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO artifact_journal_entries (root, sequence, key, data) VALUES (?, ?, ?, ?)`, l.root, int64(e.Sequence), key, e.Data); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE artifact_journal_roots SET latest = ? WHERE root = ?`, int64(e.Sequence), l.root); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		out, existing = e, false
		return nil
	})
	if err != nil {
		return backend.Entry{}, false, err
	}
	if !existing {
		l.backend.wakeLocal(l.root, l, out.Sequence)
	}
	return out, existing, nil
}

func (l *log) Watch(hook func()) func() {
	if l.isClosed() {
		return func() {}
	}
	return l.backend.watch(l, l.root, hook)
}

func (l *log) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

// --- High-level plugin helper ---

// OpenArtifactsOptions configures OpenArtifacts for plugins or CLI tools that
// need direct multi-process CAS + Artifact catalog access without opening
// lineage or assertions journals.
type OpenArtifactsOptions struct {
	// ReadOnly opens the SQLite catalog journal in read-only mode (mode=ro,
	// query_only=1) and avoids creating staging directories inside storeDir.
	ReadOnly bool
	// Relaxed uses PRAGMA synchronous=NORMAL on writes.
	Relaxed bool
	// IndexedMetadata sets the catalog's indexed metadata keys when creating a
	// brand-new store. When opening an existing store, the persisted catalog
	// config is read automatically so callers never drift with ErrConfig.
	IndexedMetadata []string
	// ExtraBases appends extra read-only CAS blob directories beyond blobs/BASES.
	ExtraBases []string
}

// ArtifactsHandle holds an open CAS + Artifacts service pair backed by a shared
// SQLite WAL catalog journal. Call Close when done.
type ArtifactsHandle struct {
	Root      string
	Blobs     *storage.Filesystem
	CAS       *cas.Service
	Artifacts *artifacts.Service
	Backend   *Backend
}

// Close closes the catalog service and then the underlying SQLite backend.
func (h *ArtifactsHandle) Close() error {
	if h == nil {
		return nil
	}
	var err error
	if h.Artifacts != nil {
		err = errors.Join(err, h.Artifacts.Close())
	}
	if h.Backend != nil {
		err = errors.Join(err, h.Backend.Close())
	}
	return err
}

// OpenArtifacts opens a lab's shared CAS blob directory (<storeDir>/blobs) and
// SQLite WAL catalog journal (<storeDir>/journals.db) for direct multi-process
// reading and (unless ReadOnly) publishing.
func OpenArtifacts(ctx context.Context, storeDir string, opts OpenArtifactsOptions) (*ArtifactsHandle, error) {
	if strings.TrimSpace(storeDir) == "" {
		return nil, errors.New("sqlite: empty store directory")
	}
	abs, err := filepath.Abs(storeDir)
	if err != nil {
		return nil, fmt.Errorf("sqlite: resolve store dir %s: %w", storeDir, err)
	}
	blobsDir := filepath.Join(abs, "blobs")
	if opts.ReadOnly {
		if _, err := os.Stat(blobsDir); err != nil {
			return nil, fmt.Errorf("sqlite: blobs dir %s: %w", blobsDir, err)
		}
	}
	blobs, err := storage.NewFilesystemWithBases(blobsDir, opts.ExtraBases...)
	if err != nil {
		return nil, err
	}
	stagingDir := os.TempDir()
	if !opts.ReadOnly {
		stagingDir = filepath.Join(abs, "staging")
		if err := os.MkdirAll(stagingDir, 0o755); err != nil {
			return nil, err
		}
	}
	content, err := cas.New(blobs, cas.Options{TempDir: stagingDir})
	if err != nil {
		return nil, err
	}

	dbPath := filepath.Join(abs, "journals.db")
	b, err := Open(ctx, dbPath, Options{
		ReadOnly: opts.ReadOnly,
		Relaxed:  opts.Relaxed,
	})
	if err != nil {
		return nil, err
	}

	indexed := append([]string(nil), opts.IndexedMetadata...)
	if rawCfg, ok, err := b.RootConfig(ctx, "catalog"); err != nil {
		return nil, errors.Join(err, b.Close())
	} else if ok {
		var parsed struct {
			Indexed []string `json:"Indexed"`
		}
		if err := json.Unmarshal(rawCfg, &parsed); err == nil {
			indexed = parsed.Indexed
		}
	}

	cat, err := artifacts.New(content, artifacts.Options{
		Root:            filepath.Join(abs, "catalog"),
		IndexedMetadata: indexed,
		Relaxed:         opts.Relaxed,
		TempDir:         stagingDir,
		Journal:         b.Opener("catalog"),
	})
	if err != nil {
		return nil, errors.Join(err, b.Close())
	}
	return &ArtifactsHandle{
		Root:      abs,
		Blobs:     blobs,
		CAS:       content,
		Artifacts: cat,
		Backend:   b,
	}, nil
}

// --- Legacy file-log migration ---

// MigrateFileRoots atomically imports legacy ASJOURNAL1 file-based journal
// roots (e.g. {"catalog": "<root>/catalog", "lineage": "<root>/lineage",
// "assertions": "<root>/assertions"}) into a new SQLite database at dbPath if
// dbPath does not yet exist. Returns (true, nil) if migration performed work,
// or (false, nil) if dbPath already existed or no legacy file logs were found.
func MigrateFileRoots(ctx context.Context, dbPath string, roots map[string]string) (bool, error) {
	absDB, err := filepath.Abs(dbPath)
	if err != nil {
		return false, fmt.Errorf("sqlite: resolve db path %s: %w", dbPath, err)
	}
	if _, err := os.Stat(absDB); err == nil {
		return false, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, err
	}

	type legacyRoot struct {
		name    string
		config  []byte
		entries []backend.Entry
	}
	var found []legacyRoot
	for name, dir := range roots {
		cfgPath := filepath.Join(dir, "config.json")
		logPath := filepath.Join(dir, "journal.log")
		cfg, cfgErr := os.ReadFile(cfgPath)
		if errors.Is(cfgErr, os.ErrNotExist) {
			continue
		}
		if cfgErr != nil {
			return false, fmt.Errorf("sqlite: read legacy config %s: %w", cfgPath, cfgErr)
		}
		entries, logErr := readLegacyFileLog(logPath)
		if logErr != nil {
			return false, fmt.Errorf("sqlite: read legacy log %s: %w", logPath, logErr)
		}
		found = append(found, legacyRoot{
			name:    name,
			config:  cfg,
			entries: entries,
		})
	}
	if len(found) == 0 {
		return false, nil
	}

	if err := os.MkdirAll(filepath.Dir(absDB), 0o755); err != nil {
		return false, err
	}
	var rnd [6]byte
	_, _ = rand.Read(rnd[:])
	tmpPath := fmt.Sprintf("%s.migrate.%d.%s", absDB, os.Getpid(), hex.EncodeToString(rnd[:]))
	cleanupTmp := func() {
		_ = os.Remove(tmpPath)
		_ = os.Remove(tmpPath + "-wal")
		_ = os.Remove(tmpPath + "-shm")
	}

	db, err := openDB(ctx, tmpPath, false, false, defaultBusyTimeout, 1)
	if err != nil {
		cleanupTmp()
		return false, err
	}
	if err := migrate(ctx, db, defaultBusyTimeout); err != nil {
		_ = db.Close()
		cleanupTmp()
		return false, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		_ = db.Close()
		cleanupTmp()
		return false, err
	}
	for _, lr := range found {
		var latest uint64
		if len(lr.entries) > 0 {
			latest = lr.entries[len(lr.entries)-1].Sequence
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO artifact_journal_roots (root, config, latest) VALUES (?, ?, ?)`, lr.name, lr.config, int64(latest)); err != nil {
			_ = tx.Rollback()
			_ = db.Close()
			cleanupTmp()
			return false, err
		}
		stmt, err := tx.PrepareContext(ctx, `INSERT INTO artifact_journal_entries (root, sequence, key, data) VALUES (?, ?, ?, ?)`)
		if err != nil {
			_ = tx.Rollback()
			_ = db.Close()
			cleanupTmp()
			return false, err
		}
		for _, e := range lr.entries {
			if _, err := stmt.ExecContext(ctx, lr.name, int64(e.Sequence), e.Key, []byte(e.Data)); err != nil {
				_ = stmt.Close()
				_ = tx.Rollback()
				_ = db.Close()
				cleanupTmp()
				return false, err
			}
		}
		if err := stmt.Close(); err != nil {
			_ = tx.Rollback()
			_ = db.Close()
			cleanupTmp()
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		_ = db.Close()
		cleanupTmp()
		return false, err
	}
	// Fold WAL into the single main DB file so Rename is atomic and leaves no
	// orphaned -wal/-shm files on Windows or Unix.
	if _, err := db.ExecContext(ctx, `PRAGMA journal_mode=DELETE`); err != nil {
		_ = db.Close()
		cleanupTmp()
		return false, err
	}
	if err := db.Close(); err != nil {
		cleanupTmp()
		return false, err
	}

	if err := os.Rename(tmpPath, absDB); err != nil {
		cleanupTmp()
		if _, statErr := os.Stat(absDB); statErr == nil {
			return false, nil // another process migrated concurrently
		}
		return false, fmt.Errorf("sqlite: install migrated db %s: %w", absDB, err)
	}
	return true, nil
}

func readLegacyFileLog(logPath string) ([]backend.Entry, error) {
	f, err := os.Open(logPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	size := info.Size()
	if size < int64(len(legacyFormat)) {
		return nil, nil
	}
	header := make([]byte, len(legacyFormat))
	if _, err := io.ReadFull(f, header); err != nil {
		return nil, err
	}
	if string(header) != legacyFormat {
		return nil, fmt.Errorf("%w: legacy header %q", backend.ErrFormat, header)
	}

	offset := int64(len(legacyFormat))
	reader := bufio.NewReaderSize(io.NewSectionReader(f, offset, size-offset), 1<<20)
	var entries []backend.Entry
	next := uint64(1)
	for offset < size {
		remaining := size - offset
		if remaining < legacyFrameHeader {
			break // torn tail
		}
		var hdr [legacyFrameHeader]byte
		if _, err := io.ReadFull(reader, hdr[:]); err != nil {
			return nil, err
		}
		frameLen := int64(binary.LittleEndian.Uint32(hdr[:4]))
		if frameLen == 0 || frameLen > legacyMaxFrameSize {
			if remaining-legacyFrameHeader <= legacyMaxFrameSize {
				break // torn tail
			}
			return nil, fmt.Errorf("%w: legacy frame length %d", backend.ErrCorrupt, frameLen)
		}
		total := legacyFrameHeader + frameLen
		if total > remaining {
			break // torn tail
		}
		payload := make([]byte, frameLen)
		if _, err := io.ReadFull(reader, payload); err != nil {
			return nil, err
		}
		if crc32.Checksum(payload, castagnoli) != binary.LittleEndian.Uint32(hdr[4:8]) {
			if total == remaining {
				break // torn tail
			}
			return nil, fmt.Errorf("%w: legacy checksum mismatch", backend.ErrCorrupt)
		}
		var e backend.Entry
		if err := json.Unmarshal(payload, &e); err != nil {
			return nil, fmt.Errorf("%w: legacy entry: %w", backend.ErrCorrupt, err)
		}
		if e.Sequence != next {
			return nil, fmt.Errorf("%w: legacy sequence %d at position %d", backend.ErrCorrupt, e.Sequence, next)
		}
		entries = append(entries, e)
		offset += total
		next++
	}
	return entries, nil
}
