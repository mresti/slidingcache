package slidingcache

import (
	"math"
	"slices"
	"time"
	"unsafe"
)

// compactEntry holds the buckets of a key in the compact encoding: 2-byte words
// in one arena per key,
//
//	buckets[0]             id of the oldest block: its number, modulo 2^16
//	buckets[1]             n, the blocks from the oldest to the newest; 0 if empty
//	buckets[2:len]         data words, sorted by timestamp
//	buckets[cap-n:cap]     the directory: how many data words each block holds,
//	                       oldest block first
//
// A block spans 2^blockShift seconds. A data word packs the offset of its
// timestamp within its block above a digit of countBits = 16-blockShift bits. A
// bucket is the run of consecutive words of one block that share an offset, and
// its count is the run read as a number in base 2^countBits, most significant
// digit first, which is never 0. A count below 2^countBits takes one word, below
// 2^(2*countBits) two, and so on: unlike a 4-byte word, a bucket pays for the
// events it holds, not for the most it might.
//
// The layout is a bucketLayout whose countBits is the digit width, maxCount the
// digit mask and maxOffset the offset mask, 2^blockShift-1 (see
// newCompactLayout); baseShift, and with it the range, is that of every other
// layout. Block ids decode against the entry's base, as a 4-byte word's
// timestamp does: the blocks a key retains lie less than 2^15 blocks after the
// base's, which Config.compactLayout ensures.
//
// It has the fields of entry[uint16] in the same order, so that a compactShard
// or a compactFingerprintShard keeps it in the map of its shard[uint16, K] and
// casts it (see asCompact).
// The invariants of entry hold, read in buckets, except that a bucket spans a
// run of words and the array also holds the header and the directory.
type compactEntry struct {
	buckets []uint16
	total   uint32
	base    int32
}

const (
	// compactWordBits is the width of a compact word, in bits.
	compactWordBits = 16
	// compactHeader is the number of words before the data: the oldest block id
	// and the block count.
	compactHeader = 2
	// compactMaxBlocks is the most whole blocks a window spans: New picks the
	// smallest block a window fills at most that many times. Fewer, wider blocks
	// leave fewer digit bits, so more buckets take a second word; more, narrower
	// ones lengthen the directory every key pays for.
	compactMaxBlocks = 16
	// minCompactDigitBits bounds the block width: a digit of fewer bits would
	// spill most buckets into several words.
	minCompactDigitBits = 4
	// maxCompactBlockDistance bounds how far after the base's block a retained
	// block may lie, half of what a 16-bit id tells apart.
	maxCompactBlockDistance = 1 << 15
	// compactCopyMaxLen is pruneCopyMaxLen in bytes: the survivor run, in words,
	// up to which prune shifts survivors to the front instead of re-slicing.
	compactCopyMaxLen = 2 * pruneCopyMaxLen
)

// compactLayout returns the compact layout of the cache's window, and false
// when the window has none: when its blocks would leave digits of fewer than
// minCompactDigitBits, which happens past 69,631 seconds (19 hours), or when
// the base is too coarse for a 16-bit block id to reach.
func (c Config) compactLayout() (bucketLayout, bool) {
	window := int64(c.WindowSize / time.Second)
	blockShift := uint(0)
	for window>>blockShift > compactMaxBlocks {
		blockShift++
	}
	if blockShift > compactWordBits-minCompactDigitBits {
		return bucketLayout{}, false
	}
	layout := newCompactLayout(c.countBits(), blockShift)
	return layout, layout.compactReaches(window)
}

// newCompactLayout returns the compact layout of blocks of 2^blockShift seconds
// for Config.CountBits countBits.
func newCompactLayout(countBits int, blockShift uint) bucketLayout {
	return newLayout(countBits, compactWordBits-blockShift, 1<<blockShift-1)
}

// compactReaches reports whether a compact layout tells apart the blocks of a
// window: the newest timestamp a key retains lies less than the window plus the
// base's granularity after the base.
func (l bucketLayout) compactReaches(window int64) bool {
	return (int64(1)<<l.baseShift+window)>>l.blockShift() < maxCompactBlockDistance
}

// fitsCompactWords reports whether this is a compact layout: one whose every
// word fits 2 bytes.
func (l bucketLayout) fitsCompactWords() bool {
	return l.floor(l.maxOffset)|int64(l.maxCount) <= math.MaxUint16
}

// blockShift is the log2 of the seconds a compact block spans.
func (l bucketLayout) blockShift() uint { return (compactWordBits - l.countBits) & 63 }

func (l bucketLayout) digitMask() uint16 { return uint16(l.maxCount) } //nolint:gosec // a digit, at most 16 bits.

// offsetWord returns the word of timestamp's offset with a digit of 0. The bits
// of the timestamp above its offset fall out of the word.
func (l bucketLayout) offsetWord(timestamp int64) uint16 {
	return uint16(l.floor(timestamp)) //nolint:gosec // truncated on purpose.
}

// asCompact returns the compact entry a compactShard keeps as e.
func asCompact(e *entry[uint16]) *compactEntry {
	return (*compactEntry)(unsafe.Pointer(e)) //nolint:gosec // same fields, see compactEntry.
}

// asEntry returns e as the entry[uint16] a compactShard keeps it as.
func (e *compactEntry) asEntry() *entry[uint16] {
	return (*entry[uint16])(unsafe.Pointer(e)) //nolint:gosec // same fields, see compactEntry.
}

// newCompactEntry returns the entry of a key whose first event landed at
// timestamp, stored under cutoff.
func newCompactEntry(l bucketLayout, timestamp, cutoff int64) *compactEntry {
	e := &compactEntry{buckets: slices.Grow([]uint16(nil), compactHeader+2), total: 1, base: l.baseFor(cutoff)}
	e.restartInPlace(l, timestamp)
	return e
}

// compactWindowWords is the bound, in words, that a compact arena grows to while
// none of its buckets takes a second word: the data, the header and the
// directory of the blocks a window spans, plus the partial blocks at its ends.
func compactWindowWords(windowBuckets int) int {
	return windowBuckets + compactHeader + compactMaxBlocks + 2
}

func (e *compactEntry) blocks() int {
	if len(e.buckets) < compactHeader {
		return 0
	}
	return int(e.buckets[1])
}

func (e *compactEntry) empty() bool { return e.blocks() == 0 }

func (e *compactEntry) exact() bool { return e.total < unknownTotal }

// dir returns the directory.
func (e *compactEntry) dir() []uint16 {
	full := e.buckets[:cap(e.buckets)]
	return full[len(full)-e.blocks():]
}

func (e *compactEntry) data() []uint16 { return e.buckets[compactHeader:] }

// free is the room between the data and the directory, in words.
func (e *compactEntry) free() int { return cap(e.buckets) - len(e.buckets) - e.blocks() }

// blockOf decodes a block id against the entry's base.
func (e *compactEntry) blockOf(l bucketLayout, id uint16) int64 {
	baseBlock := l.base(e.base) >> l.blockShift()
	return baseBlock + int64(id-uint16(baseBlock)) //nolint:gosec // truncated on purpose.
}

// timeOf returns the timestamp of a word of block. Unlike bucketLayout's, the
// shift by countBits is not masked: 1-second blocks shift the word by all of
// its 16 bits, which must leave 0.
func timeOf(l bucketLayout, block int64, w uint16) int64 {
	return block<<l.blockShift() | int64(w>>l.countBits)
}

func (e *compactEntry) oldestTime(l bucketLayout) int64 {
	return timeOf(l, e.blockOf(l, e.buckets[0]), e.buckets[compactHeader])
}

func (e *compactEntry) newestTime(l bucketLayout) int64 {
	b := e.buckets
	return timeOf(l, e.blockOf(l, b[0]+b[1]-1), b[len(b)-1])
}

// restartInPlace makes timestamp the only bucket of an entry whose array has
// room for one. Re-slicing e.buckets in place, here and in appendNewest, only
// writes its length, where assigning another slice to it would also pay the
// write barrier of its pointer.
func (e *compactEntry) restartInPlace(l bucketLayout, timestamp int64) {
	e.buckets = e.buckets[:compactHeader+1]
	b := e.buckets
	b[0] = uint16(timestamp >> l.blockShift()) //nolint:gosec // an id, truncated on purpose.
	b[1] = 1
	b[2] = l.offsetWord(timestamp) | 1
	b[:cap(b)][cap(b)-1] = 1
}

// inNewestBlock reports whether timestamp lies in the newest block. It
// compares block ids, which only tells blocks apart within 2^16 of each other:
// the Store that calls it has pruned the entry, so both lie in the window.
func (e *compactEntry) inNewestBlock(l bucketLayout, timestamp int64) bool {
	b := e.buckets
	return len(b) > compactHeader && uint16(timestamp>>l.blockShift()) == b[0]+b[1]-1 //nolint:gosec // an id.
}

// incrementNewest counts an event of the newest block in the newest bucket, the
// bucket of offset, when it needs no carry, and reports whether it did.
func (e *compactEntry) incrementNewest(l bucketLayout, offset uint16) bool {
	last := len(e.buckets) - 1
	if w := e.buckets[last]; w&^l.digitMask() != offset || w&l.digitMask() == l.digitMask() {
		return false
	}
	e.buckets[last]++
	return true
}

// appendNewest counts an event of the newest block in a new bucket after the
// newest one, the bucket of offset, when it follows it and the array has room
// for its word, and reports whether it did.
func (e *compactEntry) appendNewest(offset uint16) bool {
	n := len(e.buckets)
	if offset <= e.buckets[n-1] || cap(e.buckets)-n <= int(e.buckets[1]) {
		return false
	}
	e.buckets = e.buckets[:n+1]
	b := e.buckets
	b[n] = offset | 1
	b[:cap(b)][cap(b)-1]++
	return true
}

// recordSlow records what incrementNewest and appendNewest do not: the first
// bucket of an emptied entry, a block newer or older than every retained one, a
// bucket inserted within a block, a carry, and an append that needs more room.
//
//go:noinline
func (e *compactEntry) recordSlow(l bucketLayout, timestamp int64, windowBuckets int) {
	if e.empty() {
		if cap(e.buckets) < compactHeader+2 {
			e.buckets = slices.Grow([]uint16(nil), compactHeader+2)
		}
		e.restartInPlace(l, timestamp)
		return
	}
	block, offset := timestamp>>l.blockShift(), l.offsetWord(timestamp)
	oldest, n := e.blockOf(l, e.buckets[0]), int64(e.blocks())
	switch {
	case block >= oldest+n:
		added := int(block - oldest - n + 1)
		e.ensureFree(added+1, windowBuckets)
		e.appendBlocks(added)
		e.insertWord(len(e.buckets)-compactHeader, int(block-oldest), offset|1)
	case block < oldest:
		added := int(oldest - block)
		e.ensureFree(added+1, windowBuckets)
		e.prependBlocks(added)
		e.buckets[0] = uint16(block) //nolint:gosec // an id, truncated on purpose.
		e.insertWord(0, 0, offset|1)
	default:
		e.recordInBlock(l, int(block-oldest), offset, windowBuckets)
	}
}

// recordInBlock counts an event of offset in directory block k: in its bucket
// when the block has one, in a new word in sorted position otherwise.
func (e *compactEntry) recordInBlock(l bucketLayout, k int, offset uint16, windowBuckets int) {
	start := e.blockStart(k)
	end := start + int(e.dir()[k])
	i := e.searchBlock(start, end, offset)
	if i < end && e.data()[i]&^l.digitMask() == offset {
		e.incrementRun(l, k, i, e.runEnd(l, i, end), windowBuckets)
		return
	}
	e.ensureFree(1, windowBuckets)
	e.insertWord(i, k, offset|1)
}

// runEnd returns the end of the run of data words from i on, below end, that
// share data[i]'s offset.
func (e *compactEntry) runEnd(l bucketLayout, i, end int) int {
	data := e.data()
	j := i
	for j < end && data[j]>>l.countBits == data[i]>>l.countBits {
		j++
	}
	return j
}

// incrementRun adds one to the count of the bucket in data[i:j], of directory
// block k, carrying from digit to digit, and gives it one more digit when every
// digit it has is full.
func (e *compactEntry) incrementRun(l bucketLayout, k, i, j, windowBuckets int) {
	data, mask := e.data(), l.digitMask()
	for p := j - 1; p >= i; p-- {
		if data[p]&mask != mask {
			data[p]++
			return
		}
		data[p] &^= mask
	}
	e.ensureFree(1, windowBuckets)
	e.insertWord(i, k, e.data()[i]|1)
}

// appendBlocks adds k empty blocks after the newest one, moving the directory
// down k words; the caller has made room for them.
func (e *compactEntry) appendBlocks(k int) {
	n := e.blocks()
	full := e.buckets[:cap(e.buckets)]
	end := len(full)
	copy(full[end-n-k:end-k], full[end-n:])
	clear(full[end-k:])
	e.buckets[1] = uint16(n + k) //nolint:gosec // at most the window's blocks.
}

// prependBlocks adds k empty blocks before the oldest one; the caller has made
// room for them and moves the oldest block id.
func (e *compactEntry) prependBlocks(k int) {
	n := e.blocks()
	full := e.buckets[:cap(e.buckets)]
	clear(full[len(full)-n-k : len(full)-n])
	e.buckets[1] = uint16(n + k) //nolint:gosec // at most the window's blocks.
}

// insertWord inserts w at data index i, a word of directory block k; the caller
// has made room for it.
func (e *compactEntry) insertWord(i, k int, w uint16) {
	at := compactHeader + i
	e.buckets = e.buckets[:len(e.buckets)+1]
	copy(e.buckets[at+1:], e.buckets[at:])
	e.buckets[at] = w
	e.dir()[k]++
}

func (e *compactEntry) ensureFree(words, windowBuckets int) {
	if e.free() < words {
		e.grow(words, windowBuckets)
	}
}

// grow moves the arena into a larger one with at least words free, sized as
// entry.grow sizes a bucket array (see grownCapacity).
func (e *compactEntry) grow(words, windowBuckets int) {
	used := len(e.buckets) + e.blocks()
	want := max(grownCapacity(used, compactWindowWords(windowBuckets)), used+words)
	e.moveTo(slices.Grow([]uint16(nil), want), 0)
}

// moveTo copies the header and the data from data index dropped on to the front
// of arena, and the directory to its end, and makes arena the entry's.
func (e *compactEntry) moveTo(arena []uint16, dropped int) {
	dir := e.dir()
	arena = append(arena[:0], e.buckets[:compactHeader]...)
	arena = append(arena, e.buckets[compactHeader+dropped:]...)
	full := arena[:cap(arena)]
	copy(full[len(full)-len(dir):], dir)
	e.buckets = arena
}

// blockStart returns the data index of the first word of directory block k,
// summing the directory from its nearer end.
func (e *compactEntry) blockStart(k int) int {
	d := e.dir()
	if k > len(d)/2 {
		start := len(e.buckets) - compactHeader
		for _, words := range d[k:] {
			start -= int(words)
		}
		return start
	}
	start := 0
	for _, words := range d[:k] {
		start += int(words)
	}
	return start
}

// searchBlock returns the data index of the first word in [start, end), the
// words of one block, whose offset is at least offset's; end if none is.
func (e *compactEntry) searchBlock(start, end int, offset uint16) int {
	data := e.data()
	low, high := start, end
	for low < high {
		mid := int(uint(low+high) >> 1)
		if data[mid] < offset {
			low = mid + 1
		} else {
			high = mid
		}
	}
	return low
}

// sumBlock returns the events held in words, the words of whole buckets of a
// single block.
func sumBlock(l bucketLayout, words []uint16) int {
	sum, run := 0, 0
	prev := uint16(math.MaxUint16) // no offset: offsets have at most 12 bits.
	for _, w := range words {
		digit := int(w & l.digitMask())
		if offset := w >> l.countBits; offset != prev {
			sum += run
			run, prev = digit, offset
			continue
		}
		run = run<<l.countBits | digit
	}
	return sum + run
}

// sumRange returns the events in data[from:to), both bucket boundaries, given
// that from lies in directory block k, which starts at data index start.
func (e *compactEntry) sumRange(l bucketLayout, k, start, from, to int) int {
	data, d := e.data(), e.dir()
	sum := 0
	for ; k < len(d) && start < to; k++ {
		end := start + int(d[k])
		if low, high := max(start, from), min(end, to); low < high {
			sum += sumBlock(l, data[low:high])
		}
		start = end
	}
	return sum
}

func (e *compactEntry) sumAll(l bucketLayout) int {
	return e.sumRange(l, 0, 0, 0, len(e.buckets)-compactHeader)
}

// retained returns the events the entry holds, expired buckets included; see
// entry.retained.
func (e *compactEntry) retained(l bucketLayout) int {
	if e.total >= unknownTotal {
		return e.recount(l)
	}
	return int(e.total)
}

// recount is entry.recount.
//
//go:noinline
func (e *compactEntry) recount(l bucketLayout) int {
	sum := e.sumAll(l)
	e.total = totalOf(sum)
	return sum
}

// allAlive reports whether the entry has a bucket and none has expired under
// cutoff.
func (e *compactEntry) allAlive(l bucketLayout, cutoff int64) bool {
	return len(e.buckets) > compactHeader && e.oldestTime(l) > cutoff
}

// oldestExpired reports whether the entry has a bucket that has expired under
// cutoff.
func (e *compactEntry) oldestExpired(l bucketLayout, cutoff int64) bool {
	return len(e.buckets) > compactHeader && e.oldestTime(l) <= cutoff
}

// liveCount is entry.liveCount: total less the expired prefix, or the sum of
// the live suffix when that is shorter or total is not exact.
func (e *compactEntry) liveCount(l bucketLayout, cutoff int64) int {
	switch {
	case e.empty():
		return 0
	case e.oldestTime(l) > cutoff:
		if !e.exact() {
			return e.sumAll(l)
		}
		return int(e.total)
	case e.newestTime(l) <= cutoff:
		return 0
	}
	if _, events, ok := e.oldestBucketOnly(l, cutoff); ok && e.exact() {
		return int(e.total) - events
	}
	k, start, firstAlive := e.cut(l, cutoff)
	if words := len(e.buckets) - compactHeader; !e.exact() || words-firstAlive < firstAlive {
		return e.sumRange(l, k, start, firstAlive, words)
	}
	return int(e.total) - e.sumRange(l, 0, 0, 0, firstAlive)
}

// oldestBucketOnly reports, for an entry whose oldest bucket has expired under
// cutoff and whose newest has not, whether the next bucket, and so every later
// one, is alive, and if so the words and the events of the oldest one: the
// compact counterpart of aliveFrom(1), which settles nearly every prune and
// liveCount of a key stored or read at least once per bucket.
func (e *compactEntry) oldestBucketOnly(l bucketLayout, cutoff int64) (words, events int, ok bool) {
	data, d := e.data(), e.dir()
	words = e.runEnd(l, 0, int(d[0]))
	next := e.blockOf(l, e.buckets[0])
	if words == int(d[0]) {
		k := 1
		for d[k] == 0 {
			k++
		}
		next += int64(k)
	}
	if timeOf(l, next, data[words]) <= cutoff {
		return 0, 0, false
	}
	return words, sumBlock(l, data[:words]), true
}

// cut returns, for a cutoff that expires some but not every bucket, the data
// index of the first live word, firstAlive, the directory block k it lies in or
// follows, and the data index start of that block.
func (e *compactEntry) cut(l bucketLayout, cutoff int64) (k, start, firstAlive int) {
	first := cutoff + 1
	k = int(first>>l.blockShift() - e.blockOf(l, e.buckets[0]))
	start = e.blockStart(k)
	return k, start, e.searchBlock(start, start+int(e.dir()[k]), l.offsetWord(first))
}

// slidesForward reports whether an exact entry whose oldest block holds two
// words or more has more survivors than prune copies to the front, once its
// first word is dropped, in an array it would not right-size: whether prune
// would drop that word by re-slicing the array forward.
func (e *compactEntry) slidesForward() bool {
	b := e.buckets
	return e.exact() && len(b)-compactHeader > compactCopyMaxLen+1 && b[:cap(b)][cap(b)-int(b[1])] >= 2 &&
		!shouldRightSize(cap(b)-1, len(b)-1+int(b[1]))
}

// onlyOldestWordExpired reports, for an entry whose oldest bucket, at oldest,
// has expired under cutoff and whose oldest block holds two words or more,
// whether that bucket is a single word and the only one expired: the bucket a
// long key sliding one bucket at a time drops on each Store.
func (e *compactEntry) onlyOldestWordExpired(l bucketLayout, oldest, cutoff int64) bool {
	first, second := e.buckets[compactHeader], e.buckets[compactHeader+1]
	return second&^l.digitMask() != first&^l.digitMask() &&
		oldest+int64(second>>l.countBits)-int64(first>>l.countBits) > cutoff
}

// dropOldestWord drops the bucket onlyOldestWordExpired reported on from an
// entry that slidesForward, re-slicing the array forward as dropData does.
func (e *compactEntry) dropOldestWord(l bucketLayout) {
	b := e.buckets
	e.total -= uint32(b[compactHeader] & l.digitMask())
	b[:cap(b)][cap(b)-int(b[1])]--
	b[1], b[2] = b[0], b[1]
	e.buckets = b[1:]
}

// prune is entry.prune: it drops every expired bucket and discounts it from an
// exact total.
func (e *compactEntry) prune(l bucketLayout, cutoff int64) {
	if e.oldestExpired(l, cutoff) {
		e.pruneExpired(l, cutoff)
	}
}

// pruneExpired prunes an entry whose oldest bucket has expired.
//
//go:noinline
func (e *compactEntry) pruneExpired(l bucketLayout, cutoff int64) {
	if e.newestTime(l) <= cutoff {
		e.clear()
		return
	}
	k, start, firstAlive := 0, 0, 0
	if words, events, ok := e.oldestBucketOnly(l, cutoff); ok {
		firstAlive = words
		if e.exact() {
			e.total -= uint32(events) //nolint:gosec // at most total, a uint32.
		}
	} else {
		k, start, firstAlive = e.cut(l, cutoff)
		if e.exact() {
			e.total -= uint32(e.sumRange(l, 0, 0, 0, firstAlive)) //nolint:gosec // at most total, a uint32.
		}
	}
	e.dropBlocks(k, firstAlive-start)
	e.dropData(firstAlive)
}

// clear empties an entry all of whose buckets expired, keeping a small array
// for the Store about to refill it, as entry.prune does.
func (e *compactEntry) clear() {
	e.total = 0
	if shouldRightSize(cap(e.buckets), 0) {
		e.buckets = nil
		return
	}
	e.buckets = e.buckets[:compactHeader]
	e.buckets[1] = 0
}

// dropBlocks removes the k oldest directory blocks, and words words of the
// next one, from the directory, then every block left empty at its front.
func (e *compactEntry) dropBlocks(k, words int) {
	d := e.dir()
	d[k] -= uint16(words) //nolint:gosec // at most the block's words.
	for d[k] == 0 {
		k++
	}
	e.buckets[0] += uint16(k) //nolint:gosec // at most the window's blocks.
	e.buckets[1] -= uint16(k) //nolint:gosec // at most the window's blocks.
}

// dropData removes the first m data words, which dropBlocks has already taken
// out of the directory, in the cheapest of entry.prune's three ways.
func (e *compactEntry) dropData(m int) {
	alive := len(e.buckets) - compactHeader - m
	if shouldRightSize(cap(e.buckets), compactHeader+alive+e.blocks()) {
		e.moveTo(slices.Grow([]uint16(nil), compactHeader+alive+e.blocks()), m)
		return
	}
	if alive <= compactCopyMaxLen {
		n := copy(e.buckets[compactHeader:], e.buckets[compactHeader+m:])
		e.buckets = e.buckets[:compactHeader+n]
		return
	}
	e.buckets[m], e.buckets[m+1] = e.buckets[0], e.buckets[1]
	e.buckets = e.buckets[m:]
}
