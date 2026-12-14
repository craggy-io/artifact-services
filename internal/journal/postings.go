package journal

import "sort"

// Postings is an in-memory inverted index from an exact key to ascending record
// sequences, rebuilt from the log on open. Callers provide their own locking.
type Postings map[string][]uint64

// Add records a sequence. Commit order makes the lists ascending.
func (p Postings) Add(key string, sequence uint64) { p[key] = append(p[key], sequence) }

// Snapshot returns a list safe to use outside the caller's lock: appends after
// this call do not change what the returned slice can see.
func (p Postings) Snapshot(key string) []uint64 {
	list := p[key]
	return list[:len(list):len(list)]
}

// IndexKey builds a posting key from parts that may contain any bytes except NUL.
func IndexKey(parts ...string) string {
	total := len(parts)
	for _, part := range parts {
		total += len(part)
	}
	key := make([]byte, 0, total)
	for i, part := range parts {
		if i > 0 {
			key = append(key, 0)
		}
		key = append(key, part...)
	}
	return string(key)
}

// Intersect merges ascending posting lists to the sequences present in all of them.
func Intersect(lists [][]uint64) []uint64 {
	if len(lists) == 0 {
		return nil
	}
	if len(lists) == 1 {
		return lists[0]
	}
	ordered := append([][]uint64(nil), lists...)
	sort.Slice(ordered, func(i, j int) bool { return len(ordered[i]) < len(ordered[j]) })
	if len(ordered[0]) == 0 {
		return nil
	}
	result := ordered[0]
	for _, list := range ordered[1:] {
		merged := make([]uint64, 0, min(len(result), len(list)))
		i, j := 0, 0
		for i < len(result) && j < len(list) {
			switch {
			case result[i] < list[j]:
				i++
			case result[i] > list[j]:
				j++
			default:
				merged = append(merged, result[i])
				i++
				j++
			}
		}
		if len(merged) == 0 {
			return nil
		}
		result = merged
	}
	return result
}

// Unite merges two ascending posting lists without duplicate sequences.
func Unite(a, b []uint64) []uint64 {
	if len(a) == 0 {
		return b
	}
	if len(b) == 0 {
		return a
	}
	merged := make([]uint64, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) || j < len(b) {
		switch {
		case j == len(b) || i < len(a) && a[i] < b[j]:
			merged = append(merged, a[i])
			i++
		case i == len(a) || b[j] < a[i]:
			merged = append(merged, b[j])
			j++
		default:
			merged = append(merged, a[i])
			i++
			j++
		}
	}
	return merged
}
