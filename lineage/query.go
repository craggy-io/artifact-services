package lineage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/craggy-io/artifact-services/artifacts"
	"github.com/craggy-io/artifact-services/internal/canon"
	"github.com/craggy-io/artifact-services/internal/journal"
	"github.com/craggy-io/artifact-services/internal/pager"
	"github.com/craggy-io/artifact-services/observability"
	"github.com/craggy-io/artifact-services/provenance"
)

func validDependencyRole(role string) bool {
	return role == "" || role == provenance.Value || role == provenance.Predicate || role == provenance.Control
}
func queryValid(q Query) error {
	if q.Kind != "" && q.Kind != "activity" && q.Kind != "relationship" && q.Kind != "revision" {
		return ErrInvalid
	}
	if q.ActivityKind != "" && q.Kind != "" && q.Kind != "activity" {
		return ErrInvalid
	}
	if q.RelationshipKind != "" && q.Kind != "" && q.Kind != "relationship" {
		return ErrInvalid
	}
	roles := map[string]string{"input": "activity", "output": "activity", "from": "relationship", "to": "relationship", "snapshot": "revision", "parent": "revision"}
	if q.ActivityKind != "" && q.RelationshipKind != "" {
		return ErrInvalid
	}
	if q.Role != "" {
		required, ok := roles[q.Role]
		if !ok || q.Ref == nil || (q.Kind != "" && q.Kind != required) || (q.ActivityKind != "" && required != "activity") || (q.RelationshipKind != "" && required != "relationship") {
			return ErrInvalid
		}
	}
	if !validDependencyRole(q.DependencyRole) || q.DependencyRole != "" && (q.Ref == nil || q.Role == "snapshot" || q.Role == "parent" || q.Role == "output" || q.Role == "from" || q.Role == "to") {
		return ErrInvalid
	}
	if q.Activity != "" && (q.Kind == "activity" || q.ActivityKind != "") {
		return ErrInvalid
	}
	if q.Limit < 0 || q.Limit > 1000 {
		return ErrInvalid
	}
	if q.Order != "" && q.Order != OrderID && q.Order != OrderSequence {
		return ErrInvalid
	}
	if q.AsOf > 0 && q.After > q.AsOf {
		return ErrInvalid
	}
	if q.Ref != nil {
		if err := q.Ref.Validate(); err != nil {
			return errors.Join(ErrInvalid, err)
		}
	}
	return nil
}
func matchesRef(want, have provenance.Ref) bool {
	return (want.Artifact == "" || want.Artifact == have.Artifact) && (want.Revision == "" || want.Revision == have.Revision) && (want.Schema == "" || want.Schema == have.Schema) && (want.Row == "" || want.Row == have.Row) && (want.Column == "" || want.Column == have.Column) &&
		(want.Occurrence == "" || want.Occurrence == have.Occurrence) && (want.Digest == "" || want.Digest == have.Digest) && (want.Path == "" || want.Path == have.Path) && (want.Length == 0 || want.Offset == have.Offset && want.Length == have.Length) &&
		(want.Assertion == "" || want.Assertion == have.Assertion) && (want.Activity == "" || want.Activity == have.Activity) && (want.URL == "" || want.URL == have.URL) && (want.Retrieval == "" || want.Retrieval == have.Retrieval)
}
func canonicalRef(ref provenance.Ref) provenance.Ref {
	if ref.Row != "" && ref.Column == "" {
		ref.Schema = ""
	}
	return ref
}

// graphKey normalizes equivalent reference spellings (including omitted vs. explicit
// GrammarVersion) so traversal maps and endpoint postings always join.
func graphKey(ref provenance.Ref) provenance.Ref {
	ref = canonicalRef(ref)
	if ref.Version == provenance.GrammarVersion {
		ref.Version = 0
	}
	return ref
}

func exactRefKey(ref provenance.Ref) string {
	r := graphKey(ref)
	var b strings.Builder
	b.Grow(r.Weight() + 32)
	writeStr := func(v string) {
		var buf [20]byte
		b.Write(strconv.AppendInt(buf[:0], int64(len(v)), 10))
		b.WriteByte(':')
		b.WriteString(v)
		b.WriteByte(';')
	}
	writeInt := func(v int64) {
		var buf [20]byte
		b.Write(strconv.AppendInt(buf[:0], v, 10))
		b.WriteByte(';')
	}
	writeInt(int64(r.Version))
	writeStr(r.Artifact)
	writeStr(r.Revision)
	writeStr(r.Schema)
	writeStr(r.Row)
	writeStr(r.Column)
	writeStr(r.Occurrence)
	writeStr(r.Digest)
	writeStr(r.Path)
	writeInt(r.Offset)
	writeInt(r.Length)
	writeStr(r.Assertion)
	writeStr(r.Activity)
	writeStr(r.URL)
	writeStr(r.Retrieval)
	return b.String()
}

func refAnchorKeys(resolved provenance.Ref) []string {
	keys := make([]string, 0, 2)
	if resolved.Artifact != "" {
		keys = append(keys, journal.IndexKey("a", resolved.Artifact))
	}
	if resolved.Revision != "" {
		keys = append(keys, journal.IndexKey("r", resolved.Revision))
	}
	if resolved.Occurrence != "" {
		keys = append(keys, journal.IndexKey("o", resolved.Occurrence))
	}
	if resolved.Digest != "" {
		keys = append(keys, journal.IndexKey("d", resolved.Digest))
	}
	if resolved.Assertion != "" {
		keys = append(keys, journal.IndexKey("s", resolved.Assertion))
	}
	if resolved.Activity != "" {
		keys = append(keys, journal.IndexKey("c", resolved.Activity))
	}
	if resolved.URL != "" {
		keys = append(keys, journal.IndexKey("u", resolved.URL, resolved.Retrieval))
	}
	return keys
}

func (s *Service) resolveLocked(ref provenance.Ref) provenance.Ref {
	if ref.Revision != "" && ref.Artifact == "" {
		if art, ok := s.revArtifacts[ID(ref.Revision)]; ok {
			ref.Artifact = string(art)
		}
	}
	return canonicalRef(ref)
}

func (s *Service) resolve(ref provenance.Ref) provenance.Ref {
	if ref.Revision != "" && ref.Artifact == "" {
		s.mu.RLock()
		art, ok := s.revArtifacts[ID(ref.Revision)]
		s.mu.RUnlock()
		if ok {
			ref.Artifact = string(art)
		} else if p, found := s.lookup(ID(ref.Revision)); found && p.Record.Revision != nil {
			ref.Artifact = string(p.Record.Revision.Artifact)
		}
	}
	return canonicalRef(ref)
}

func (s *Service) refCandidatesLocked(qRef provenance.Ref, role, depRole string) []uint64 {
	ev := s.evidenceSeqs[:len(s.evidenceSeqs):len(s.evidenceSeqs)]
	if depRole != "" {
		return ev
	}
	want := s.resolveLocked(qRef)
	anchors := refAnchorKeys(want)
	lists := make([][]uint64, 0, len(anchors))
	for _, k := range anchors {
		lists = append(lists, s.refs.Snapshot(k))
	}
	direct := journal.Intersect(lists)
	if role == "" || role == "input" || role == "output" {
		return journal.Unite(direct, ev)
	}
	return direct
}
func (s *Service) List(ctx context.Context, q Query) (page Page, result error) {
	ctx, span := start(ctx, "list", "")
	defer func() { span.End(result) }()
	if err := s.requireOpen(ctx); err != nil {
		return page, err
	}
	if err := ctx.Err(); err != nil {
		return page, err
	}
	if err := queryValid(q); err != nil {
		return page, err
	}
	metadata, err := s.normalizePredicates(q.Metadata)
	if err != nil {
		return page, err
	}
	q.Metadata = metadata
	if q.Cursor == "" && q.Ref != nil && q.Ref.Detailed() {
		if s.options.ValidateSelector == nil {
			return page, ErrUnsupportedSelector
		}
		if err := s.options.ValidateSelector(observability.WithInternal(ctx), *q.Ref); err != nil {
			return page, err
		}
	}
	if q.Limit == 0 {
		q.Limit = 100
	}
	if q.Order == OrderID {
		q.Order = ""
	}
	cursor := q.Cursor
	q.Cursor = ""
	sequences, next, err := s.pages.Page(q, cursor, q.Limit, func() ([]uint64, error) {
		scanned := int64(0)
		defer func() {
			if scanned > 0 {
				span.Count("scanned", scanned)
			}
		}()
		type hit struct {
			id       ID
			sequence uint64
		}
		hits := []hit{}
		budget := &mappingBudget{}
		work := 0
		visit := func(p persisted) error {
			scanned++
			match, err := s.matchRecord(ctx, q, p, budget, &work)
			if err != nil {
				return err
			}
			if match {
				hits = append(hits, hit{p.Record.ID, p.Record.Sequence})
			}
			return nil
		}
		if err := s.eachCandidate(ctx, q, visit); err != nil {
			return nil, err
		}
		if q.Order == OrderSequence {
			sort.Slice(hits, func(i, j int) bool { return hits[i].sequence < hits[j].sequence })
		} else {
			sort.Slice(hits, func(i, j int) bool { return hits[i].id < hits[j].id })
		}
		ordered := make([]uint64, len(hits))
		for i, h := range hits {
			ordered[i] = h.sequence
		}
		return ordered, nil
	})
	if err != nil {
		return page, queryFailure(err)
	}
	if err := ctx.Err(); err != nil {
		return page, err
	}
	records := make([]Record, 0, len(sequences))
	for _, sequence := range sequences {
		entry, err := s.journal.At(sequence)
		if err != nil {
			return page, err
		}
		p, err := decodePersisted(entry)
		if err != nil {
			return page, err
		}
		records = append(records, p.Record)
	}
	span.Count("returned", int64(len(records)))
	return Page{Records: records, NextCursor: next}, nil
}

// eachCandidate answers from an index when the query has an indexed predicate, so
// the scanned count is the matching records rather than the whole journal.
func (s *Service) eachCandidate(ctx context.Context, q Query, visit func(persisted) error) error {
	if q.AsOf > 0 && q.After >= q.AsOf {
		return nil
	}
	s.mu.RLock()
	var lists [][]uint64
	if q.History != "" {
		lists = append(lists, s.histories.Snapshot(q.History))
	}
	for key, value := range q.Metadata {
		lists = append(lists, s.metadata.Snapshot(journal.IndexKey(key, string(value))))
	}
	if q.Ref != nil {
		lists = append(lists, s.refCandidatesLocked(*q.Ref, q.Role, q.DependencyRole))
	}
	s.mu.RUnlock()
	if len(lists) > 0 {
		for _, sequence := range journal.Intersect(lists) {
			if q.After > 0 && sequence <= q.After {
				continue
			}
			if q.AsOf > 0 && sequence > q.AsOf {
				break
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			entry, err := s.journal.At(sequence)
			if err != nil {
				return err
			}
			p, err := decodePersisted(entry)
			if err != nil {
				return err
			}
			if err := visit(p); err != nil {
				return err
			}
		}
		return nil
	}
	return s.journal.Scan(ctx, q.After, q.AsOf, func(entry journal.Entry) error {
		p, err := decodePersisted(entry)
		if err != nil {
			return err
		}
		return visit(p)
	})
}

func (s *Service) matchRecord(ctx context.Context, q Query, p persisted, budget *mappingBudget, work *int) (bool, error) {
	if q.After > 0 && p.Record.Sequence <= q.After {
		return false, nil
	}
	if q.AsOf > 0 && p.Record.Sequence > q.AsOf {
		return false, nil
	}
	if !q.IncludeInternal && p.Category == observability.Internal {
		return false, nil
	}
	r := p.Record
	if q.Kind != "" && kind(r) != q.Kind {
		return false, nil
	}
	if q.ActivityKind != "" && (r.Activity == nil || r.Activity.Kind != q.ActivityKind) {
		return false, nil
	}
	if q.RelationshipKind != "" && (r.Relationship == nil || r.Relationship.Kind != q.RelationshipKind) {
		return false, nil
	}
	if q.History != "" && (r.Revision == nil || r.Revision.History != q.History) {
		return false, nil
	}
	if len(q.Metadata) > 0 {
		metadata := recordMetadata(r)
		for key, value := range q.Metadata {
			have, ok := metadata[key]
			if !ok {
				return false, nil
			}
			normalized, err := canon.IndexedScalar(have)
			if err != nil || !bytes.Equal(normalized, value) {
				return false, nil
			}
		}
	}
	if q.Activity != "" {
		var establishing ID
		if r.Relationship != nil {
			establishing = r.Relationship.Activity
		}
		if r.Revision != nil {
			establishing = r.Revision.Activity
		}
		if establishing != q.Activity {
			return false, nil
		}
	}
	if q.Ref == nil {
		return true, nil
	}
	match := false
	want := s.resolve(*q.Ref)
	check := func(role string, ref provenance.Ref) {
		if (q.Role == "" || q.Role == role) && matchesRef(want, s.resolve(ref)) {
			match = true
		}
	}
	if q.DependencyRole == "" {
		if a := r.Activity; a != nil {
			for _, ref := range a.Inputs {
				check("input", ref)
			}
			for _, ref := range a.Outputs {
				check("output", ref)
			}
		}
		if e := r.Relationship; e != nil {
			check("from", e.From)
			check("to", e.To)
		}
		if v := r.Revision; v != nil {
			check("snapshot", provenance.Ref{Artifact: string(v.Artifact), Revision: string(r.ID)})
			for _, parent := range v.Parents {
				check("parent", provenance.Ref{Revision: string(parent)})
			}
		}
	}
	if !match && (q.Role == "" || q.Role == "input" || q.Role == "output") {
		err := s.eachMappingBudget(ctx, r, budget, func(_ int, _ Evidence, m provenance.Mapping) error {
			*work += len(m.Inputs) + 1
			if *work > 100000 {
				return ErrLimit
			}
			if q.DependencyRole == "" && (q.Role == "" || q.Role == "output") && matchesRef(want, s.resolve(m.Output)) {
				match = true
			}
			for _, d := range m.Inputs {
				if (q.DependencyRole == "" || q.DependencyRole == d.Role) && (q.Role == "" || q.Role == "input") && matchesRef(want, s.resolve(d.Ref)) {
					match = true
				}
			}
			return nil
		})
		if err != nil {
			return false, err
		}
	}
	return match, nil
}

type traversalItem struct {
	Node      *Node
	Edge      *Edge
	Truncated bool
	Reason    string
	Coverage  []provenance.Coverage
}

func normalizeFreePredicates(metadata map[string]json.RawMessage) (map[string]json.RawMessage, error) {
	if len(metadata) == 0 {
		return nil, nil
	}
	if len(metadata) > 16 {
		return nil, fmt.Errorf("%w: predicate count", ErrInvalid)
	}
	predicates := make(map[string]json.RawMessage, len(metadata))
	for key, value := range metadata {
		if key == "" || len(key) > 256 {
			return nil, fmt.Errorf("%w: metadata key", ErrInvalid)
		}
		normalized, err := canon.IndexedScalar(value)
		if err != nil {
			return nil, fmt.Errorf("%w: metadata %q: %w", ErrInvalid, key, err)
		}
		predicates[key] = normalized
	}
	return predicates, nil
}

func normalizeTraversal(q *TraversalQuery) error {
	if err := q.Root.Validate(); err != nil {
		return errors.Join(ErrInvalid, err)
	}
	if q.Direction == "" {
		q.Direction = "outgoing"
	}
	if q.Direction != "outgoing" && q.Direction != "incoming" && q.Direction != "both" {
		return ErrInvalid
	}
	if q.AsOf > 0 && q.After > q.AsOf {
		return ErrInvalid
	}
	metadata, err := normalizeFreePredicates(q.Metadata)
	if err != nil {
		return err
	}
	q.Metadata = metadata
	if len(q.Kinds) == 0 {
		q.Kinds = []string{"derived-from"}
	}
	if len(q.Kinds) > 32 {
		return ErrLimit
	}
	q.Kinds = append([]string(nil), q.Kinds...)
	sort.Strings(q.Kinds)
	for i, k := range q.Kinds {
		if k == "" || (i > 0 && k == q.Kinds[i-1]) {
			return ErrInvalid
		}
	}
	if q.MaxDepth == 0 {
		q.MaxDepth = 4
	}
	if q.MaxNodes == 0 {
		q.MaxNodes = 1000
	}
	if q.MaxResults == 0 {
		q.MaxResults = 2000
	}
	if q.Limit == 0 {
		q.Limit = 100
	}
	if q.MaxDepth < 0 || q.MaxDepth > 32 || q.MaxNodes < 1 || q.MaxNodes > 10000 || q.MaxResults < 1 || q.MaxResults > 20000 || q.Limit < 1 || q.Limit > 1000 || !validDependencyRole(q.DependencyRole) {
		return ErrInvalid
	}
	return nil
}
func (s *Service) Traverse(ctx context.Context, q TraversalQuery) (page TraversalPage, result error) {
	ctx, span := start(ctx, "traverse", "")
	defer func() { span.End(result) }()
	if err := s.requireOpen(ctx); err != nil {
		return page, err
	}
	if err := ctx.Err(); err != nil {
		return page, err
	}
	if err := normalizeTraversal(&q); err != nil {
		return page, err
	}
	cursor := q.Cursor
	q.Cursor = ""
	if cursor == "" {
		if err := s.validateRef(observability.WithInternal(ctx), q.Root); err != nil {
			return page, err
		}
	}
	items, next, err := s.traversals.Page(q, cursor, q.Limit, func() ([]traversalItem, error) { return s.traverseSnapshot(ctx, q) })
	if err != nil {
		return page, queryFailure(err)
	}
	if err := ctx.Err(); err != nil {
		return page, err
	}
	page.NextCursor = next
	for _, item := range items {
		if item.Node != nil {
			page.Nodes = append(page.Nodes, *item.Node)
		}
		if item.Edge != nil {
			page.Edges = append(page.Edges, *item.Edge)
		}
		page.Truncated = item.Truncated
		page.Reason = item.Reason
		if len(item.Coverage) > 0 {
			page.Coverage = item.Coverage
		}
	}
	span.Count("returned_nodes", int64(len(page.Nodes)))
	span.Count("returned_edges", int64(len(page.Edges)))
	return page, nil
}

// recordMetadata returns a record's caller metadata, whichever payload it has.
func recordMetadata(r Record) map[string]json.RawMessage {
	switch {
	case r.Activity != nil:
		return r.Activity.Metadata
	case r.Relationship != nil:
		return r.Relationship.Metadata
	case r.Revision != nil:
		return r.Revision.Metadata
	}
	return nil
}

func (s *Service) traverseSnapshot(ctx context.Context, q TraversalQuery) ([]traversalItem, error) {
	// Edges are expanded lazily along the BFS frontier from resident endpoint
	// postings, bounded to effectiveMax and within the work budget.
	watermark := s.journal.Sequence()
	effectiveMax := watermark
	if q.AsOf > 0 && q.AsOf < effectiveMax {
		effectiveMax = q.AsOf
	}
	records := map[ID]*persisted{}
	lookup := func(id ID) *persisted {
		if p, ok := records[id]; ok {
			return p
		}
		var found *persisted
		if p, ok := s.lookup(id); ok && p.Record.Sequence <= effectiveMax {
			found = &p
		}
		records[id] = found
		return found
	}
	resolve := func(ref provenance.Ref) provenance.Ref {
		if ref.Revision != "" && ref.Artifact == "" {
			s.mu.RLock()
			art, ok := s.revArtifacts[ID(ref.Revision)]
			s.mu.RUnlock()
			if ok {
				if p := lookup(ID(ref.Revision)); p != nil && p.Record.Revision != nil {
					ref.Artifact = string(art)
				}
			} else if p := lookup(ID(ref.Revision)); p != nil && p.Record.Revision != nil {
				ref.Artifact = string(p.Record.Revision.Artifact)
			}
		}
		return canonicalRef(ref)
	}
	matchesMetadata := func(r Record) bool {
		if len(q.Metadata) == 0 {
			return true
		}
		meta := recordMetadata(r)
		var actMeta map[string]json.RawMessage
		actLoaded := false
		for key, want := range q.Metadata {
			have, ok := meta[key]
			if !ok {
				if !actLoaded {
					actLoaded = true
					var actID ID
					if r.Relationship != nil {
						actID = r.Relationship.Activity
					} else if r.Revision != nil {
						actID = r.Revision.Activity
					}
					if actID != "" {
						if p := lookup(actID); p != nil && p.Record.Activity != nil {
							actMeta = p.Record.Activity.Metadata
						}
					}
				}
				have, ok = actMeta[key]
			}
			if !ok {
				return false
			}
			norm, err := canon.IndexedScalar(have)
			if err != nil || !bytes.Equal(norm, want) {
				return false
			}
		}
		return true
	}
	// All expanded adjacency is bounded independently of user result/page limits.
	type candidate struct {
		edge     Edge
		internal bool
	}
	adjacency := map[provenance.Ref][]candidate{}
	budget := &mappingBudget{}
	total := 0
	workBytes := 0
	coverages := []provenance.Coverage{}
	coverageNodes := map[provenance.Ref]map[string]provenance.Coverage{}
	selectedCoverage := map[string]provenance.Coverage{}
	selected := map[string]bool{}
	for _, k := range q.Kinds {
		selected[k] = true
	}
	add := func(e Edge, internal bool) error {
		if !selected[e.Kind] || q.DependencyRole != "" && e.DependencyRole != q.DependencyRole {
			return nil
		}
		total++
		workBytes += len(e.Expression) + len(e.ID) + e.From.Weight() + e.To.Weight() + 128
		if total > 100000 || workBytes > 32<<20 {
			return ErrLimit
		}
		e.From = resolve(e.From)
		e.To = resolve(e.To)
		c := candidate{edge: e, internal: internal}
		if q.Direction == "outgoing" || q.Direction == "both" {
			fromK := graphKey(e.From)
			adjacency[fromK] = append(adjacency[fromK], c)
		}
		if q.Direction == "incoming" || q.Direction == "both" {
			toK := graphKey(e.To)
			adjacency[toK] = append(adjacency[toK], c)
		}
		return nil
	}
	if q.After < effectiveMax && selected["derived-from"] && (q.Root.Detailed() || q.DependencyRole != "") {
		s.mu.RLock()
		evSeqs := s.evidenceSeqs[:len(s.evidenceSeqs):len(s.evidenceSeqs)]
		s.mu.RUnlock()
		for _, seq := range evSeqs {
			if q.After > 0 && seq <= q.After {
				continue
			}
			if seq > effectiveMax {
				break
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			entry, err := s.journal.At(seq)
			if err != nil {
				return nil, err
			}
			p, err := decodePersisted(entry)
			if err != nil {
				return nil, err
			}
			r := p.Record
			if !matchesMetadata(r) {
				continue
			}
			internal := p.Category == observability.Internal
			err = s.eachMappingBudget(ctx, r, budget, func(index int, e Evidence, m provenance.Mapping) error {
				coverageID := string(r.ID) + "/" + string(e.Artifact) + "/" + e.Path
				refs := []provenance.Ref{m.Output}
				for _, d := range m.Inputs {
					if q.DependencyRole == "" || q.DependencyRole == d.Role {
						refs = append(refs, d.Ref)
					}
				}
				for _, ref := range refs {
					k := graphKey(resolve(ref))
					if coverageNodes[k] == nil {
						coverageNodes[k] = map[string]provenance.Coverage{}
					}
					if _, ok := coverageNodes[k][coverageID]; !ok {
						workBytes += 256 + len(coverageID)
						if workBytes > 32<<20 {
							return ErrLimit
						}
						coverageNodes[k][coverageID] = e.Coverage
					}
				}
				for i, d := range m.Inputs {
					copy := e
					activity := r.ID
					if r.Relationship != nil {
						activity = r.Relationship.Activity
					}
					if err := add(Edge{ID: fmt.Sprintf("%s/mapping/%d/%d", r.ID, index, i), Kind: "derived-from", From: m.Output, To: d.Ref, Activity: activity, DependencyRole: d.Role, Evidence: &copy, Expression: m.Expression}, internal); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				return nil, err
			}
		}
	}

	expanded := map[provenance.Ref]bool{}
	loadedDirect := map[uint64]bool{}
	expandNode := func(ref provenance.Ref) error {
		k := graphKey(ref)
		if expanded[k] {
			return nil
		}
		expanded[k] = true
		if q.After >= effectiveMax {
			return nil
		}
		keyStr := exactRefKey(k)
		s.mu.RLock()
		var outList, inList []uint64
		if q.Direction == "outgoing" || q.Direction == "both" {
			outList = s.outEdges.Snapshot(keyStr)
		}
		if q.Direction == "incoming" || q.Direction == "both" {
			inList = s.inEdges.Snapshot(keyStr)
		}
		s.mu.RUnlock()
		for _, seq := range journal.Unite(outList, inList) {
			if q.After > 0 && seq <= q.After {
				continue
			}
			if seq > effectiveMax {
				break
			}
			if loadedDirect[seq] {
				continue
			}
			loadedDirect[seq] = true
			if err := ctx.Err(); err != nil {
				return err
			}
			entry, err := s.journal.At(seq)
			if err != nil {
				return err
			}
			p, err := decodePersisted(entry)
			if err != nil {
				return err
			}
			r := p.Record
			if !matchesMetadata(r) {
				continue
			}
			internal := p.Category == observability.Internal
			if e := r.Relationship; e != nil {
				if err := add(Edge{ID: string(r.ID), Kind: e.Kind, From: e.From, To: e.To, Activity: e.Activity}, internal); err != nil {
					return err
				}
			}
			if v := r.Revision; v != nil {
				for _, parent := range v.Parents {
					if err := add(Edge{ID: fmt.Sprintf("%s/%s", r.ID, parent), Kind: "revision-of", From: provenance.Ref{Revision: string(r.ID), Artifact: string(v.Artifact)}, To: provenance.Ref{Revision: string(parent)}, Activity: v.Activity}, internal); err != nil {
						return err
					}
				}
			}
		}
		sort.Slice(adjacency[k], func(i, j int) bool {
			a, b := adjacency[k][i].edge, adjacency[k][j].edge
			if a.Kind != b.Kind {
				return a.Kind < b.Kind
			}
			return a.ID < b.ID
		})
		return nil
	}

	root := resolve(q.Root)
	rootKey := graphKey(root)
	queue := []Node{{Ref: root, Depth: 0}}
	seenNodes := map[provenance.Ref]bool{rootKey: true}
	// Edge IDs join record IDs with '/', and record IDs may themselves contain
	// '/', so identity must include the resolved endpoints, not just the ID text.
	type edgeKey struct {
		kind, id string
		from, to provenance.Ref
	}
	keyOf := func(e Edge) edgeKey { return edgeKey{e.Kind, e.ID, graphKey(e.From), graphKey(e.To)} }
	seenEdges := map[edgeKey]bool{}
	nodes := []Node{}
	edges := []Edge{}
	truncated := false
	reason := ""
	visibility := map[string]bool{}
	var visibilityErr error
	visible := func(ref provenance.Ref) bool {
		if q.IncludeInternal {
			return true
		}
		if ref.Revision != "" {
			if p := lookup(ID(ref.Revision)); p != nil && p.Category == observability.Internal {
				return false
			}
		}
		if ref.Occurrence != "" {
			key := "occurrence/" + ref.Occurrence
			if v, ok := visibility[key]; ok {
				return v
			}
			occurrence, e := s.artifacts.GetOccurrence(observability.WithInternal(ctx), artifacts.OccurrenceID(ref.Occurrence))
			if e != nil {
				visibilityErr = e
				return false
			}
			visibility[key] = occurrence.Category != observability.Internal
			return visibility[key]
		}
		if ref.Artifact != "" {
			if v, ok := visibility[ref.Artifact]; ok {
				return v
			}
			category, e := s.artifacts.Category(observability.WithInternal(ctx), artifacts.ID(ref.Artifact))
			if e != nil {
				visibilityErr = e
				return false
			}
			v := category != observability.Internal
			visibility[ref.Artifact] = v
			return v
		}
		return true
	}
	if visible(root) {
		nodes = append(nodes, queue[0])
	}
	for len(queue) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		node := queue[0]
		queue = queue[1:]
		nodeK := graphKey(node.Ref)
		if err := expandNode(node.Ref); err != nil {
			return nil, err
		}
		if visible(node.Ref) {
			for id, coverage := range coverageNodes[nodeK] {
				selectedCoverage[id] = coverage
				if len(selectedCoverage) > 64 {
					return nil, ErrLimit
				}
			}
		}
		if node.Depth >= q.MaxDepth {
			for _, c := range adjacency[nodeK] {
				if !seenEdges[keyOf(c.edge)] {
					truncated = true
					if reason == "" {
						reason = "depth"
					}
					break
				}
			}
			continue
		}
		for _, c := range adjacency[nodeK] {
			e := c.edge
			identity := keyOf(e)
			if seenEdges[identity] {
				continue
			}
			if len(seenEdges) >= q.MaxResults {
				truncated = true
				reason = "results"
				queue = nil
				break
			}
			other := e.To
			if graphKey(other) == nodeK {
				other = e.From
			}
			otherK := graphKey(other)
			if !seenNodes[otherK] && len(seenNodes) >= q.MaxNodes {
				truncated = true
				reason = "nodes"
				continue
			}
			seenEdges[identity] = true
			if !seenNodes[otherK] {
				seenNodes[otherK] = true
				next := Node{Ref: other, Depth: node.Depth + 1}
				queue = append(queue, next)
				if visible(other) {
					nodes = append(nodes, next)
				}
			}
			if (q.IncludeInternal || !c.internal) && visible(e.From) && visible(e.To) {
				edges = append(edges, e)
			}
		}
	}
	if visibilityErr != nil {
		return nil, visibilityErr
	}
	coverageIDs := make([]string, 0, len(selectedCoverage))
	for id := range selectedCoverage {
		coverageIDs = append(coverageIDs, id)
	}
	sort.Strings(coverageIDs)
	for _, id := range coverageIDs {
		coverages = append(coverages, selectedCoverage[id])
	}
	// One bounded item may carry one node and one edge; both page collections are
	// independently <= Limit. Repeat snapshot metadata so every page is truthful.
	count := len(nodes)
	if len(edges) > count {
		count = len(edges)
	}
	if count == 0 {
		count = 1
	}
	items := make([]traversalItem, count)
	for i := range items {
		item := &items[i]
		item.Truncated = truncated
		item.Reason = reason
		item.Coverage = coverages
		if i < len(nodes) {
			n := nodes[i]
			item.Node = &n
		}
		if i < len(edges) {
			e := edges[i]
			item.Edge = &e
		}
	}
	return items, nil
}

func queryFailure(err error) error {
	if errors.Is(err, pager.ErrCursor) {
		return errors.Join(ErrCursor, ErrInvalid, err)
	}
	if errors.Is(err, pager.ErrCapacity) {
		return errors.Join(ErrLimit, err)
	}
	return err
}
