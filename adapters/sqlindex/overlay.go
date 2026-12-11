package sqlindex

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	sqlite "modernc.org/sqlite"
)

// BasesSuffix is the sibling file next to an index database (e.g.
// index.sqlite.bases) listing read-only base index databases, one absolute path
// per line (blank lines and lines starting with # are skipped).
const BasesSuffix = ".bases"

// maxBases bounds how many read-only base databases one Index attaches
// (transitively), staying safely under SQLite's default SQLITE_MAX_ATTACHED (10)
// while leaving room for main, temp, and Export.
const maxBases = 8

type tableSpec struct {
	name string
	pk   []string
}

// overlayTables lists every indexed table except positions (which merges by MAX).
var overlayTables = []tableSpec{
	{name: "artifacts", pk: []string{"id"}},
	{name: "occurrences", pk: []string{"id"}},
	{name: "tree_entries", pk: []string{"artifact", "path"}},
	{name: "kinds", pk: []string{"id"}},
	{name: "assertions", pk: []string{"id"}},
	{name: "activities", pk: []string{"id"}},
	{name: "relationships", pk: []string{"id"}},
	{name: "revisions", pk: []string{"id"}},
	{name: "refs", pk: []string{"owner", "owner_id", "role", "position"}},
	{name: "table_rows", pk: []string{"artifact", "row_id"}},
}

// resolveBases gathers every read-only base DB for mainPath from mainPath.bases
// and explicit, recursively following each base's own .bases file, newest-first.
func resolveBases(mainPath string, explicit []string) ([]string, error) {
	absMain, err := filepath.Abs(mainPath)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{filepath.Clean(absMain): true}
	var out []string
	var addBase func(rawPath, owner string) error
	var readFile func(owner string) error

	addBase = func(rawPath, owner string) error {
		base := strings.TrimSpace(rawPath)
		if base == "" {
			return nil
		}
		if !filepath.IsAbs(base) {
			return fmt.Errorf("%w: base %q of %s is not an absolute path", ErrBaseMissing, base, owner)
		}
		base = filepath.Clean(base)
		if seen[base] {
			return nil
		}
		info, err := os.Stat(base)
		if err != nil || info.IsDir() {
			return fmt.Errorf("%w: base %s of %s", ErrBaseMissing, base, owner)
		}
		seen[base] = true
		out = append(out, base)
		if len(out) > maxBases {
			return fmt.Errorf("sqlindex: %s attaches more than %d bases", absMain, maxBases)
		}
		return readFile(base)
	}

	readFile = func(owner string) error {
		raw, err := os.ReadFile(owner + BasesSuffix)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		for _, line := range strings.Split(string(raw), "\n") {
			trimmed := strings.TrimSpace(line)
			if trimmed == "" || strings.HasPrefix(trimmed, "#") {
				continue
			}
			if err := addBase(trimmed, owner); err != nil {
				return err
			}
		}
		return nil
	}

	if err := readFile(absMain); err != nil {
		return nil, err
	}
	for _, b := range explicit {
		if err := addBase(b, absMain); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// baseSchemaName returns the SQLite attached schema name for base index i.
func baseSchemaName(i int) string {
	return fmt.Sprintf("base_%d", i)
}

// baseAttachDSN builds a read-only SQLite URI for attaching a base DB.
// When the base has no non-empty WAL sidecar, immutable=1 is enabled so
// concurrent readers share the snapshot with zero locks or sidecar files.
func baseAttachDSN(path string) string {
	query := url.Values{"mode": {"ro"}}
	if info, err := os.Stat(path + "-wal"); err != nil || info.Size() == 0 {
		query.Set("immutable", "1")
	}
	return fileURI(path, query)
}

// fileURI builds an RFC 3986 / SQLite file: URI that properly escapes spaces,
// '#', '?', and '%' on both Windows (C:/...) and Unix (/...).
func fileURI(path string, query url.Values) string {
	slash := filepath.ToSlash(path)
	if !strings.HasPrefix(slash, "/") {
		slash = "/" + slash
	}
	return (&url.URL{Scheme: "file", Path: slash, RawQuery: query.Encode()}).String()
}

// overlayViews returns the CREATE TEMP VIEW statements that project layers
// (ordered newest-first, e.g. ["main", "base_0", ...]) under viewPrefix+name.
func overlayViews(layers []string, viewPrefix string) []string {
	stmts := make([]string, 0, len(overlayTables)+1)
	// positions merges by MAX(sequence) per journal.
	posArms := make([]string, len(layers))
	for i, l := range layers {
		posArms[i] = fmt.Sprintf("SELECT journal, sequence FROM %s.positions", l)
	}
	stmts = append(stmts, fmt.Sprintf(
		"CREATE TEMP VIEW %spositions AS SELECT journal, MAX(sequence) AS sequence FROM (%s) GROUP BY journal",
		viewPrefix, strings.Join(posArms, " UNION ALL "),
	))

	for _, tbl := range overlayTables {
		arms := make([]string, len(layers))
		arms[0] = fmt.Sprintf("SELECT * FROM %s.%s", layers[0], tbl.name)
		for i := 1; i < len(layers); i++ {
			conds := make([]string, i)
			for j := 0; j < i; j++ {
				pkMatch := make([]string, len(tbl.pk))
				for k, col := range tbl.pk {
					pkMatch[k] = fmt.Sprintf("m.%s = b.%s", col, col)
				}
				conds[j] = fmt.Sprintf("NOT EXISTS (SELECT 1 FROM %s.%s m WHERE %s)", layers[j], tbl.name, strings.Join(pkMatch, " AND "))
			}
			arms[i] = fmt.Sprintf("SELECT b.* FROM %s.%s b WHERE %s", layers[i], tbl.name, strings.Join(conds, " AND "))
		}
		stmts = append(stmts, fmt.Sprintf(
			"CREATE TEMP VIEW %s%s AS %s",
			viewPrefix, tbl.name, strings.Join(arms, " UNION ALL "),
		))
	}
	return stmts
}

type attachConnector struct {
	driver.Connector
	bases    []string
	readOnly bool
	viewSQL  []string
}

func (c *attachConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	execer, ok := conn.(driver.ExecerContext)
	if !ok {
		_ = conn.Close()
		return nil, errors.New("sqlindex: sqlite driver connection does not support ExecContext")
	}
	for i, base := range c.bases {
		attachSQL := fmt.Sprintf("ATTACH DATABASE ? AS %s", baseSchemaName(i))
		args := []driver.NamedValue{{Ordinal: 1, Value: baseAttachDSN(base)}}
		if _, err := execer.ExecContext(ctx, attachSQL, args); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("sqlindex: attach base %s: %w", base, err)
		}
	}
	if c.readOnly {
		for _, stmt := range c.viewSQL {
			if _, err := execer.ExecContext(ctx, stmt, nil); err != nil {
				_ = conn.Close()
				return nil, fmt.Errorf("sqlindex: create overlay view: %w", err)
			}
		}
		if _, err := execer.ExecContext(ctx, "PRAGMA query_only = 1", nil); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("sqlindex: enable query_only: %w", err)
		}
	}
	return conn, nil
}

func openDB(rawDSN string, bases []string, readOnly bool) (*sql.DB, error) {
	if len(bases) == 0 {
		return sql.Open("sqlite", rawDSN)
	}
	baseConn, err := sqlite.NewConnector(rawDSN)
	if err != nil {
		return nil, err
	}
	var views []string
	if readOnly {
		layers := make([]string, 0, 1+len(bases))
		layers = append(layers, "main")
		for i := range bases {
			layers = append(layers, baseSchemaName(i))
		}
		views = overlayViews(layers, "")
	}
	return sql.OpenDB(&attachConnector{
		Connector: baseConn,
		bases:     bases,
		readOnly:  readOnly,
		viewSQL:   views,
	}), nil
}

// validateBaseSchemas checks that every attached base database matches SchemaVersion.
func (x *Index) validateBaseSchemas() error {
	for i, base := range x.bases {
		var version int
		if err := x.write.QueryRow(fmt.Sprintf("PRAGMA %s.user_version", baseSchemaName(i))).Scan(&version); err != nil {
			return fmt.Errorf("sqlindex: check schema version of base %s: %w", base, err)
		}
		if version != SchemaVersion {
			return fmt.Errorf("%w: base %s has %d, want %d", ErrSchemaVersion, base, version, SchemaVersion)
		}
	}
	return nil
}

// journalPosition returns the highest indexed sequence for journal across main
// and every attached base database.
func (x *Index) journalPosition(ctx context.Context, journal string) (uint64, error) {
	var maxPos uint64
	check := func(schema string) error {
		var pos uint64
		err := x.write.QueryRowContext(ctx, fmt.Sprintf("SELECT sequence FROM %s.positions WHERE journal = ?", schema), journal).Scan(&pos)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if pos > maxPos {
			maxPos = pos
		}
		return nil
	}
	if err := check("main"); err != nil {
		return 0, err
	}
	for i := range x.bases {
		if err := check(baseSchemaName(i)); err != nil {
			return 0, err
		}
	}
	return maxPos, nil
}

// artifactInBase reports whether content-addressed artifact id already exists in
// any attached base database.
func (x *Index) artifactInBase(ctx context.Context, tx *sql.Tx, id string) (bool, error) {
	for i := range x.bases {
		var exists int
		err := tx.QueryRowContext(ctx, fmt.Sprintf("SELECT 1 FROM %s.artifacts WHERE id = ?", baseSchemaName(i)), id).Scan(&exists)
		if err == nil {
			return true, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return false, err
		}
	}
	return false, nil
}

// retractBaseAssertion copies an assertion from the newest base that holds it
// into main.assertions with current=0, retracted=1, ended_at=seq.
func (x *Index) retractBaseAssertion(ctx context.Context, tx *sql.Tx, id string, seq uint64) error {
	for i := range x.bases {
		res, err := tx.ExecContext(ctx, fmt.Sprintf(`INSERT OR REPLACE INTO main.assertions(
			id, kind, key, value, replaces, activity, actor, writer, sequence, current, retracted, ended_at, ended_by, internal
		) SELECT id, kind, key, value, replaces, activity, actor, writer, sequence, 0, 1, ?, ended_by, internal
		FROM %s.assertions WHERE id = ?`, baseSchemaName(i)), seq, id)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			return nil
		}
	}
	return nil
}

// endBaseAssertion copies a replaced assertion from the newest base that holds
// it into main.assertions with current=0, ended_at=seq, ended_by=endedBy.
func (x *Index) endBaseAssertion(ctx context.Context, tx *sql.Tx, id string, seq uint64, endedBy string) error {
	for i := range x.bases {
		res, err := tx.ExecContext(ctx, fmt.Sprintf(`INSERT OR REPLACE INTO main.assertions(
			id, kind, key, value, replaces, activity, actor, writer, sequence, current, retracted, ended_at, ended_by, internal
		) SELECT id, kind, key, value, replaces, activity, actor, writer, sequence, 0, retracted, ?, ?, internal
		FROM %s.assertions WHERE id = ?`, baseSchemaName(i)), seq, endedBy, id)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			return nil
		}
	}
	return nil
}

// exportMerged writes a standalone database at path containing the merged rows
// from main and every attached base database.
func (x *Index) exportMerged(ctx context.Context, path string) (result error) {
	if _, err := os.Stat(path); err == nil {
		return fmt.Errorf("sqlindex: export target already exists: %s", path)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	// Checkpoint main so the read-only attach below sees every committed page.
	_, _ = x.write.ExecContext(ctx, "PRAGMA wal_checkpoint(PASSIVE)")

	dst, err := sql.Open("sqlite", dsn(path, "rwc", "busy_timeout(10000)"))
	if err != nil {
		return err
	}
	dst.SetMaxOpenConns(1)
	defer func() {
		result = errors.Join(result, dst.Close())
		if result != nil {
			for _, suffix := range []string{"", "-wal", "-shm"} {
				_ = os.Remove(path + suffix)
			}
		}
	}()
	if _, err := dst.ExecContext(ctx, schemaSQL); err != nil {
		return err
	}
	if _, err := dst.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d", SchemaVersion)); err != nil {
		return err
	}

	// Attach main (src_0) and every base (src_1..src_k) read-only on dst's single connection.
	sources := make([]string, 0, 1+len(x.bases))
	sources = append(sources, x.options.Path)
	sources = append(sources, x.bases...)
	layers := make([]string, len(sources))
	for i, src := range sources {
		layers[i] = fmt.Sprintf("src_%d", i)
		srcDSN := dsn(src, "ro", "busy_timeout(10000)")
		if i > 0 {
			srcDSN = baseAttachDSN(src)
		}
		if _, err := dst.ExecContext(ctx, fmt.Sprintf("ATTACH DATABASE ? AS %s", layers[i]), srcDSN); err != nil {
			return fmt.Errorf("sqlindex: export attach %s: %w", src, err)
		}
	}
	for _, stmt := range overlayViews(layers, "export_") {
		if _, err := dst.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("sqlindex: export view: %w", err)
		}
	}
	tx, err := dst.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if result != nil {
			result = errors.Join(result, tx.Rollback())
		}
	}()
	for _, table := range indexedTables {
		if _, err := tx.ExecContext(ctx, fmt.Sprintf("INSERT INTO main.%s SELECT * FROM temp.export_%s", table, table)); err != nil {
			return fmt.Errorf("sqlindex: export table %s: %w", table, err)
		}
	}
	return tx.Commit()
}
