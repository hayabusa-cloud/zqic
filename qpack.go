// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// QPACK static table per RFC 9204 Appendix A.
// 99 entries indexed 0–98, generated from real Internet traffic analysis.

// QpackEntry represents a name-value pair in the QPACK static table.
type QpackEntry struct {
	Name  string
	Value string
}

// qpackStaticTable is the QPACK static table (RFC 9204 Appendix A).
// Indexed 0–98, optimized for smallest byte encoding of common headers.
var qpackStaticTable = [99]QpackEntry{
	{":authority", ""},
	{":path", "/"},
	{"age", "0"},
	{"content-disposition", ""},
	{"content-length", "0"},
	{"cookie", ""},
	{"date", ""},
	{"etag", ""},
	{"if-modified-since", ""},
	{"if-none-match", ""},
	{"last-modified", ""},
	{"link", ""},
	{"location", ""},
	{"referer", ""},
	{"set-cookie", ""},
	{":method", "CONNECT"},
	{":method", "DELETE"},
	{":method", "GET"},
	{":method", "HEAD"},
	{":method", "OPTIONS"},
	{":method", "POST"},
	{":method", "PUT"},
	{":scheme", "http"},
	{":scheme", "https"},
	{":status", "103"},
	{":status", "200"},
	{":status", "304"},
	{":status", "404"},
	{":status", "503"},
	{"accept", "*/*"},
	{"accept", "application/dns-message"},
	{"accept-encoding", "gzip, deflate, br"},
	{"accept-ranges", "bytes"},
	{"access-control-allow-headers", "cache-control"},
	{"access-control-allow-headers", "content-type"},
	{"access-control-allow-origin", "*"},
	{"cache-control", "max-age=0"},
	{"cache-control", "max-age=2592000"},
	{"cache-control", "max-age=604800"},
	{"cache-control", "no-cache"},
	{"cache-control", "no-store"},
	{"cache-control", "public, max-age=31536000"},
	{"content-encoding", "br"},
	{"content-encoding", "gzip"},
	{"content-type", "application/dns-message"},
	{"content-type", "application/javascript"},
	{"content-type", "application/json"},
	{"content-type", "application/x-www-form-urlencoded"},
	{"content-type", "image/gif"},
	{"content-type", "image/jpeg"},
	{"content-type", "image/png"},
	{"content-type", "text/css"},
	{"content-type", "text/html; charset=utf-8"},
	{"content-type", "text/plain"},
	{"content-type", "text/plain;charset=utf-8"},
	{"range", "bytes=0-"},
	{"strict-transport-security", "max-age=31536000"},
	{"strict-transport-security", "max-age=31536000; includesubdomains"},
	{"strict-transport-security", "max-age=31536000; includesubdomains; preload"},
	{"vary", "accept-encoding"},
	{"vary", "origin"},
	{"x-content-type-options", "nosniff"},
	{"x-xss-protection", "1; mode=block"},
	{":status", "100"},
	{":status", "204"},
	{":status", "206"},
	{":status", "302"},
	{":status", "400"},
	{":status", "403"},
	{":status", "421"},
	{":status", "425"},
	{":status", "500"},
	{"accept-language", ""},
	{"access-control-allow-credentials", "FALSE"},
	{"access-control-allow-credentials", "TRUE"},
	{"access-control-allow-headers", "*"},
	{"access-control-allow-methods", "get"},
	{"access-control-allow-methods", "get, post, options"},
	{"access-control-allow-methods", "options"},
	{"access-control-expose-headers", "content-length"},
	{"access-control-request-headers", "content-type"},
	{"access-control-request-method", "get"},
	{"access-control-request-method", "post"},
	{"alt-svc", "clear"},
	{"authorization", ""},
	{"content-security-policy", "script-src 'none'; object-src 'none'; base-uri 'none'"},
	{"early-data", "1"},
	{"expect-ct", ""},
	{"forwarded", ""},
	{"if-range", ""},
	{"origin", ""},
	{"purpose", "prefetch"},
	{"server", ""},
	{"timing-allow-origin", "*"},
	{"upgrade-insecure-requests", "1"},
	{"user-agent", ""},
	{"x-forwarded-for", ""},
	{"x-frame-options", "deny"},
	{"x-frame-options", "sameorigin"},
}

// qpackStaticNameIndex maps header names to their first occurrence
// in the static table for name-only references.
var qpackStaticNameIndex map[string]int
var qpackNextName [len(qpackStaticTable)]uint8 // next larger index with the same name, or zero

func init() {
	qpackStaticNameIndex = make(map[string]int, 64)
	for i := len(qpackStaticTable) - 1; i >= 0; i-- {
		name := qpackStaticTable[i].Name
		qpackNextName[i] = uint8(qpackStaticNameIndex[name])
		qpackStaticNameIndex[name] = i
	}
}

// QpackStaticLookup looks up an exact name+value match in the static table.
// Returns (index, true) on match, or (-1, false) if not found.
func QpackStaticLookup(name, value string) (int, bool) {
	_, exact := qpackStaticIndices(name, value)
	return exact, exact >= 0
}

func qpackStaticIndices(name, value string) (first, exact int) {
	first, ok := QpackStaticLookupName(name)
	if !ok {
		return -1, -1
	}
	for i := first; ; i = int(qpackNextName[i]) {
		if qpackStaticTable[i].Value == value {
			return first, i
		}
		if qpackNextName[i] == 0 {
			return first, -1
		}
	}
}

// QpackStaticLookupName looks up a name-only match in the static table.
// Returns (index, true) for the first entry with matching name.
func QpackStaticLookupName(name string) (int, bool) {
	idx, ok := qpackStaticNameIndex[name]
	return idx, ok
}

// QpackStaticGet returns the entry at the given static table index.
// Returns (entry, true) if index is valid (0–98).
func QpackStaticGet(index int) (QpackEntry, bool) {
	if index < 0 || index >= len(qpackStaticTable) {
		return QpackEntry{}, false
	}
	return qpackStaticTable[index], true
}

// QpackDynTable is a ring-buffer-based QPACK dynamic table per RFC 9204 §3.2.
// Entries are stored with absolute indexing; the table evicts oldest entries
// first when capacity is exceeded.
type QpackDynTable struct {
	entries   []QpackEntry
	entrySize []int // per-entry overhead: len(name) + len(value) + 32
	head      int   // ring write position
	count     int   // number of live entries
	cap       int   // maximum table capacity in bytes
	size      int   // current table size in bytes
	insertCnt int   // absolute insert count (monotonically increasing)
}

// NewQpackDynTable creates a dynamic table with the given byte capacity.
func NewQpackDynTable(capacity int) *QpackDynTable {
	return &QpackDynTable{
		entries:   make([]QpackEntry, 4),
		entrySize: make([]int, 4),
		cap:       capacity,
	}
}

// qpackEntrySize computes the size of a table entry per RFC 9204 §3.2.1:
// the sum of the lengths of the name and value plus 32.
func qpackEntrySize(name, value string) int {
	return len(name) + len(value) + 32
}

// Insert adds an entry to the dynamic table, evicting oldest entries as needed.
// Returns false if the entry is too large to ever fit.
func (dt *QpackDynTable) Insert(name, value string) bool {
	sz := qpackEntrySize(name, value)
	if sz > dt.cap {
		return false
	}

	// Evict until there is room
	for dt.size+sz > dt.cap && dt.count > 0 {
		dt.evict()
	}

	// Grow ring if needed
	if dt.count >= len(dt.entries) {
		dt.grow()
	}

	idx := (dt.head + dt.count) % len(dt.entries)
	dt.entries[idx] = QpackEntry{Name: name, Value: value}
	dt.entrySize[idx] = sz
	dt.count++
	dt.size += sz
	dt.insertCnt++
	return true
}

// Get returns the entry at absolute index. Absolute index 0 is the first
// entry ever inserted. Returns (entry, true) if valid.
func (dt *QpackDynTable) Get(absIndex int) (QpackEntry, bool) {
	// Absolute index range: [insertCnt - count, insertCnt - 1]
	base := dt.insertCnt - dt.count
	if absIndex < base || absIndex >= dt.insertCnt {
		return QpackEntry{}, false
	}
	ringIdx := (dt.head + (absIndex - base)) % len(dt.entries)
	return dt.entries[ringIdx], true
}

// InsertCount returns the total number of insertions (monotonic).
func (dt *QpackDynTable) InsertCount() int {
	return dt.insertCnt
}

// Size returns the current size in bytes.
func (dt *QpackDynTable) Size() int {
	return dt.size
}

// Capacity returns the maximum capacity in bytes.
func (dt *QpackDynTable) Capacity() int {
	return dt.cap
}

// Count returns the number of live entries.
func (dt *QpackDynTable) Count() int {
	return dt.count
}

// SetCapacity updates the dynamic table capacity, evicting as needed.
func (dt *QpackDynTable) SetCapacity(cap int) {
	dt.cap = cap
	for dt.size > dt.cap && dt.count > 0 {
		dt.evict()
	}
}

func (dt *QpackDynTable) evict() {
	if dt.count == 0 {
		return
	}
	dt.size -= dt.entrySize[dt.head]
	dt.entries[dt.head] = QpackEntry{}
	dt.entrySize[dt.head] = 0
	dt.head = (dt.head + 1) % len(dt.entries)
	dt.count--
}

func (dt *QpackDynTable) grow() {
	newCap := len(dt.entries) * 2
	newEntries := make([]QpackEntry, newCap)
	newSizes := make([]int, newCap)
	for i := 0; i < dt.count; i++ {
		src := (dt.head + i) % len(dt.entries)
		newEntries[i] = dt.entries[src]
		newSizes[i] = dt.entrySize[src]
	}
	dt.entries = newEntries
	dt.entrySize = newSizes
	dt.head = 0
}

// QpackPrefixInt encodes a QPACK/HPACK prefixed integer per RFC 7541 §5.1.
// prefix is the number of prefix bits (1–8). Returns bytes written.
func QpackPrefixInt(dst []byte, value int, prefix int) int {
	if len(dst) == 0 || prefix < 1 || prefix > 8 {
		return 0
	}
	maxPrefix := (1 << prefix) - 1
	prefixMask := byte(maxPrefix)
	prefixBase := dst[0] &^ prefixMask
	if value < maxPrefix {
		dst[0] = prefixBase | byte(value)
		return 1
	}
	dst[0] = prefixBase | prefixMask
	value -= maxPrefix
	n := 1
	for value >= 128 {
		if n >= len(dst) {
			return 0
		}
		dst[n] = byte(value&0x7f) | 0x80
		value >>= 7
		n++
	}
	if n >= len(dst) {
		return 0
	}
	dst[n] = byte(value)
	return n + 1
}

// QpackConsumePrefixInt decodes a QPACK/HPACK prefixed integer.
// Returns (value, bytesConsumed). bytesConsumed=0 means error/truncated.
func QpackConsumePrefixInt(data []byte, prefix int) (int, int) {
	if len(data) == 0 || prefix < 1 || prefix > 8 {
		return 0, 0
	}
	maxPrefix := (1 << prefix) - 1
	value := int(data[0]) & maxPrefix
	if value < maxPrefix {
		return value, 1
	}
	shift := 0
	for i := 1; i < len(data); i++ {
		b := data[i]
		if shift > 56 {
			return 0, 0 // overflow protection
		}
		value += int(b&0x7f) << shift
		shift += 7
		if b&0x80 == 0 {
			return value, i + 1
		}
	}
	return 0, 0 // truncated
}
