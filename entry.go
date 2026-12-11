package slidingcache

import (
	"math"
	"slices"
)

// word packs one Precision bucket of a key: the bucket timestamp in the high
// bits and the number of events that landed in it in the low bits. How the word
// is split is not fixed by this type; a bucketLayout decides it per Cache, and
// every read and write of a word goes through one.
//
// A packed word comes in two widths. An 8-byte word has room for the whole
// timestamp, a 4-byte word only for its low bits, the timestamp modulo
// 2^offsetBits seconds. Either way the entry's base supplies the rest: every
// timestamp an entry retains lies less than 2^offsetBits seconds after its
// base, so subtracting the base's own low bits in the word's width, which
// wraps, gives the distance of a timestamp from the base whatever its high bits
// were. New picks one width per Cache (see Config.bucketLayout), so no
// operation branches on it: entry and shard are generic over the word, and the
// compiler builds each of them once per width.
//
// Events that share a bucket are indistinguishable to the window semantics, so
// storing a count instead of one timestamp per event is lossless. Packing that
// count next to the timestamp instead of beside it in a struct halves the size
// of a bucket, and keeps ordering comparisons a plain integer comparison on the
// word taken relative to the base: the timestamp occupies the most significant
// bits, so a later timestamp always makes a larger word whatever the count.
//
// The count occupying the low bits also makes counting one more event into a
// bucket an increment of the word itself, which is what the record methods do
// once accepts has confirmed there is room; incrementing a full count would
// carry into the timestamp instead.
//
// A 2-byte word is the third width, and a different encoding: a shard of
// uint16 holds compact entries, whose words are the digits of their buckets'
// counts (see compactEntry). entry[uint16] is only ever the type the shard map
// stores them as, and none of the methods below is called on it.
type word interface{ uint16 | uint32 | uint64 }

const (
	// defaultCountBits is the count width of a Config that leaves CountBits
	// zero: a million events per bucket, with timestamps reaching the year
	// 280,707, which suits every ordinary workload.
	defaultCountBits = 20
	// minCountBits and maxCountBits bound Config.CountBits. Below the minimum a
	// bucket would spill so often that the memory saved on timestamp bits is
	// lost several times over; above the maximum the timestamp bits would start
	// excluding real Unix epochs. Config.CountBits documents both ends.
	minCountBits = 8
	maxCountBits = 24
	// minNarrowCountBits is the narrowest count a 4-byte word is given: a window
	// that leaves fewer bits for the count gets 8-byte words instead, because
	// below 4,095 events per word a busy bucket spills into enough words to lose
	// what the narrower word saves.
	minNarrowCountBits = 12
	// narrowWordBits is the width of a 4-byte word, in bits.
	narrowWordBits = 32
	// baseBits is the width of the base an entry keeps (see entry.base).
	baseBits = 32
)

// bucketLayout fixes, for one Cache, how a bucket word is split between the
// timestamp and the count, and how coarse the base of an entry is.
//
// It is built once by New and copied by value into the Cache and into every
// shard, and the entry methods take it by value as well. Holding it by value
// costs about 3% on Store against the compile-time constants it replaces, and
// is the cheapest of the variants measured: a pointer field adds a load and an
// aliasing barrier the compiler cannot see through, and deriving the count
// bounds from countBits on the fly pushes the record methods past the
// inliner's budget.
//
// It must keep to four fields: the compiler keeps a struct of up to four
// fields in registers, and copies a larger one through memory at every inlined
// method that takes it, which cost 20-40% on Store when the timestamp range
// was two more fields. The range is derived from baseShift instead.
type bucketLayout struct {
	// countBits is the width of the count in a word; the rest of the word holds
	// the timestamp, or its low bits in a 4-byte word.
	countBits uint
	// maxCount is both the largest count a word holds and the mask that reads
	// it back. A bucket that reaches it spills into a further word with the same
	// timestamp, so no event is lost.
	maxCount int
	// baseShift is the granularity of an entry's base: the base is a multiple of
	// 2^baseShift seconds, stored divided by it, which is what lets 32 bits
	// cover the whole range of timestamps below.
	baseShift uint
	// maxOffset is the furthest, in seconds, a timestamp may lie after its
	// entry's base and still be told apart by a word.
	maxOffset int64
}

// newWideLayout returns the layout of 8-byte words for Config.CountBits
// countBits: the count in the low countBits bits and the whole timestamp above
// it, which every window fits.
func newWideLayout(countBits int) bucketLayout {
	bits := uint(countBits)
	return newLayout(countBits, bits, 1<<(63-bits)-1)
}

// newNarrowLayout returns the layout of 4-byte words with wordCountBits count
// bits for Config.CountBits countBits: the low 32-wordCountBits bits of the
// timestamp above the count.
func newNarrowLayout(countBits int, wordCountBits uint) bucketLayout {
	return newLayout(countBits, wordCountBits, 1<<(narrowWordBits-wordCountBits)-1)
}

func newLayout(countBits int, wordCountBits uint, maxOffset int64) bucketLayout {
	return bucketLayout{
		countBits: wordCountBits,
		maxCount:  1<<wordCountBits - 1,
		baseShift: uint(64 - countBits - baseBits),
		maxOffset: maxOffset,
	}
}

// rangeBits is the number of bits, beside the sign, of the bucket timestamps
// Store and Get accept: those a word of 63-CountBits timestamp bits packs,
// whatever the width of the cache's words. The base's granularity is chosen so
// that 32 bits cover them, so it follows from baseShift.
func (l bucketLayout) rangeBits() uint { return (l.baseShift + baseBits - 1) & 63 }

// minTimestamp and maxTimestamp bound the bucket timestamps, in seconds, that
// Store and Get accept.
func (l bucketLayout) minTimestamp() int64 { return -1 << l.rangeBits() }

func (l bucketLayout) maxTimestamp() int64 { return 1<<l.rangeBits() - 1 }

// maxWindow is the longest WindowSize, in seconds, whose buckets this layout
// tells apart. An entry rebased under a cutoff keeps timestamps from one past
// the cutoff to the high-water mark, a window after the cutoff, and its base
// lies up to 2^baseShift-1 seconds before the first of them; the last must lie
// within maxOffset of the base.
func (l bucketLayout) maxWindow() int64 {
	return l.maxOffset + 2 - 1<<l.baseShift
}

// fitsNarrowWords reports whether every word of this layout fits 4 bytes: the
// word of the furthest offset with a full count.
func (l bucketLayout) fitsNarrowWords() bool {
	return l.floor(l.maxOffset)|int64(l.maxCount) <= math.MaxUint32
}

// inRange reports whether a bucket timestamp is accepted by this layout.
// A timestamp fits rangeBits bits beside its sign exactly when shifting those
// bits out leaves nothing but copies of the sign.
func (l bucketLayout) inRange(timestamp int64) bool {
	return timestamp>>l.rangeBits() == timestamp>>63
}

// floor packs a bucket timestamp with a count of zero into the bits of an
// 8-byte word; a 4-byte word keeps the low half. The record methods add the
// count to it, the searches compare words against the floor of their target,
// and an entry's words are taken relative to the floor of its base.
//
// The layout's methods work on the bits of a word held in an int64 rather than
// on the word type, so that they are plain functions: the inliner charges a
// call from one generic method into another extra, which pushed the record
// methods past its budget, and the compiled code loads a dictionary for it.
//
// Every shift by countBits or baseShift is masked to 63, which neither ever
// exceeds: an unmasked shift by a variable costs a compare and a select on each
// use, for the counts of 64 and more that Go defines and the hardware does not.
func (l bucketLayout) floor(timestamp int64) int64 { return timestamp << (l.countBits & 63) }

// offset unpacks the timestamp of a word taken relative to the floor of a base:
// the distance between the two timestamps, in seconds.
func (l bucketLayout) offset(relative int64) int64 { return relative >> (l.countBits & 63) }

func (l bucketLayout) count(w int64) int { return int(w & int64(l.maxCount)) }

func (l bucketLayout) full(w int64) bool { return l.count(w) == l.maxCount }

// sameBucket reports whether w holds the timestamp floor is the floor of, and
// accepts whether it also has room for one more event. Two words of one
// timestamp differ only in their count bits, so their XOR is then w's count,
// with no bit above them; of two different timestamps within maxOffset of each
// other, it has timestamp bits set, which make it exceed any count or, in the
// sign bit of an 8-byte word, negative. Both words are the bits of the same
// word type.
func (l bucketLayout) sameBucket(w, floor int64) bool { return (w^floor)>>(l.countBits&63) == 0 }

func (l bucketLayout) accepts(w, floor int64) bool {
	x := w ^ floor
	return x >= 0 && x < int64(l.maxCount)
}

// base expands the stored base of an entry into seconds.
func (l bucketLayout) base(stored int32) int64 { return int64(stored) << (l.baseShift & 63) }

// baseFor returns the stored base an entry takes under cutoff: one past the
// cutoff, rounded down to the base's granularity, and never below the range,
// where a cache that has not observed an epoch yet puts its cutoff. The
// conversion is exact: the range spans 2^(64-CountBits) seconds, which
// baseShift divides down to the 2^32 values of an int32, and math.MinInt32
// stands for minTimestamp.
func (l bucketLayout) baseFor(cutoff int64) int32 {
	return int32(max((cutoff+1)>>(l.baseShift&63), math.MinInt32)) //nolint:gosec // in range, see above.
}

// unknownTotal is the smallest entry total that is not exact: a key retaining
// that many events or more no longer tracks its total, but sums its words
// instead, and the first Store that finds the sum back below unknownTotal
// records it again (see entry.recount). A Store adds its event to the total
// unconditionally, which cannot wrap: it starts from at most unknownTotal,
// half of what a uint32 holds, and recounts before it returns whenever it
// reaches unknownTotal.
const unknownTotal = 1 << 31

// entry holds the buckets of a single key.
//
// Invariants, maintained by every method below:
//
//   - every timestamp in buckets lies at or after base and at most maxOffset
//     seconds after it. A Store moves base to one past the cutoff it prunes
//     with, rounded down to the base's granularity, which every timestamp it
//     keeps or records is after by less than the window plus that granularity,
//     and New gives a layout only to a window it fits (see maxWindow).
//   - buckets is sorted by timestamp, non-decreasing. Adjacent buckets share a
//     timestamp only when the earlier one is full, which is how a bucket that
//     outgrows the count of one word spills into the next.
//   - every count is >= 1: a bucket exists only once an event landed in it.
//   - total equals the sum of the counts, expired buckets included, or is
//     unknownTotal when that sum does not fit below it, and exceeds it only
//     within a Store. It is the number of events physically retained, which
//     liveCount and prune keep in step with the slice.
//   - len(buckets) is bounded by WindowSize/Precision once the key has been
//     pruned, regardless of the event rate, because the live window spans that
//     many distinct timestamps, plus one extra word per full bucket count that a
//     single timestamp receives. Between a prune and the next one the
//     length may exceed the bound by the expired prefix, which the next Store or
//     sweep of the key drops.
//
// total and base are 32 bits each so that, beside the slice header, the entry
// fills the 32-byte size class exactly: an int64 for either would put it in the
// 48-byte class, 16 bytes more on every key.
type entry[W word] struct {
	buckets []W
	total   uint32
	// base is the timestamp every word is decoded against, in units of
	// 2^baseShift seconds (see bucketLayout.base).
	base int32
}

// newEntry returns the entry of a key whose first event landed at timestamp,
// stored under cutoff.
func newEntry[W word](l bucketLayout, timestamp, cutoff int64) *entry[W] {
	return &entry[W]{buckets: []W{W(l.floor(timestamp)) | 1}, total: 1, base: l.baseFor(cutoff)}
}

// rebase moves the base under cutoff, for a Store that has just pruned the
// entry under that cutoff: every timestamp the entry keeps is after it, and so
// is every one the Store can record. Moving the base touches no word, since a
// word keeps only the low bits of its timestamp.
//
// Only Store rebases. Get and the janitor read their cutoff before they take
// the shard lock, so it can be older than the one the entry was last rebased
// under, and moving the base back to it could put retained timestamps out of a
// word's reach.
func (e *entry[W]) rebase(l bucketLayout, cutoff int64) { e.base = l.baseFor(cutoff) }

// insert records one event at timestamp, growing the bucket array against a
// window of windowBuckets buckets when it is full (see grownCapacity).
//
// It is the composition of countOne, inOrder, recordInOrder, appendGrowing and
// recordOutOfOrder. The hot path in shard.store calls those directly instead of
// insert: inOrder and recordInOrder each fit the inliner's budget, so an
// in-order event is recorded without a call at all, whereas insert combines
// them with the out-of-order path and no longer fits, which would cost a call
// on every Store. Only the out-of-order path and an in-order event that finds
// the array full, which do not fit either, pay one.
func (e *entry[W]) insert(l bucketLayout, timestamp int64, windowBuckets int) {
	e.countOne()
	if e.inOrder(l, timestamp) {
		if floor := W(l.floor(timestamp)); !e.recordInOrder(l, floor) {
			e.appendGrowing(floor, windowBuckets)
		}
		return
	}
	e.recordOutOfOrder(l, timestamp, windowBuckets)
}

// inOrder reports whether timestamp is at least as new as every stored bucket,
// which includes repeats of the newest one. Such arrivals are recorded without
// searching or shifting anything.
//
// It compares the newest word, taken relative to the base, against the last
// word timestamp can have, which takes no unpacking; timestamp is one a Store
// is about to record, so it lies within the entry's reach.
func (e *entry[W]) inOrder(l bucketLayout, timestamp int64) bool {
	n := len(e.buckets)
	floorBase, floor := e.relativeFloor(l, timestamp)
	return n == 0 || e.buckets[n-1]-floorBase <= floor|W(l.maxCount)
}

// recordInOrder counts an event for which inOrder returned true, floor being
// the floor of its timestamp: it increments the newest bucket when the event
// repeats it, and appends a new bucket otherwise, whether because the timestamp
// is new or because the newest bucket has no room left. A hot key therefore
// pays an increment per event rather than a slice growth, and its bucket count
// tracks elapsed time instead of event volume.
//
// It reports false, and records nothing, when the event needs a new bucket and
// the array has no room for one; the caller then records it with appendGrowing.
// Leaving the growth out keeps this method within the inliner's budget, and so
// does taking the floor instead of the timestamp.
//
// The event lies within maxOffset of the newest bucket, as every timestamp a
// Store records does of every one the entry keeps, so the newest word and the
// floor of the event compare as stored, base or not.
func (e *entry[W]) recordInOrder(l bucketLayout, floor W) bool {
	n := len(e.buckets)
	if n > 0 && l.accepts(int64(e.buckets[n-1]), int64(floor)) {
		e.buckets[n-1]++
		return true
	}
	if n == cap(e.buckets) {
		return false
	}
	e.buckets = e.buckets[:n+1]
	e.buckets[n] = floor | 1
	return true
}

// appendGrowing records, in a new bucket, an in-order event that recordInOrder
// found no room for, floor being the floor of its timestamp.
//
// It is kept out of line: inlined, it puts the growth and the copy into
// shard.store next to the hot path, which cost BenchmarkStoreHotKeyNanos about
// 1% although that benchmark grows its array less than once per million Stores.
//
//go:noinline
func (e *entry[W]) appendGrowing(floor W, windowBuckets int) {
	e.grow(windowBuckets)
	e.buckets = append(e.buckets, floor|1)
}

// grow moves the buckets of an entry whose array is full into a larger one,
// sized by grownCapacity and rounded up to the allocator's size class, so that
// the words the class adds are usable room rather than waste. Both record paths
// call it in place of letting append grow the array (see grownCapacity).
func (e *entry[W]) grow(windowBuckets int) {
	grown := slices.Grow([]W(nil), grownCapacity(len(e.buckets), windowBuckets))
	e.buckets = append(grown, e.buckets...)
}

// grownCapacity is the capacity, before rounding up to a size class, that a
// full entry holding n words grows to, for a window of windowBuckets buckets.
//
// It replaces append's growth, which doubles a slice up to 256 elements and
// adds about a quarter beyond, and then rounds up: an entry keeps the capacity
// it last grew to, so that growth is what a key that has stopped growing pays
// for. Under append a key of 600 buckets held 864 words, and one filling a
// 3-hour window of 10,800 held 14,336.
//
//   - Below growthDoublingMax words it doubles, as append does. The size classes
//     of arrays that small are a few words apart, so a smaller step would save
//     at most 8 bytes and cost one more reallocation.
//   - From there it adds a quarter: a 600-bucket key ends up in 768 words. An
//     eighth would fill that key into 672 words, but allocate 40% more on the
//     way, and buys nothing once the key slides: prune re-slices a long
//     survivor run forward, which gives up the room before it, so a sliding
//     entry regrows from what it retains, and 600 words plus an eighth land in
//     the 768-word class too.
//   - It never grows past the window plus an eighth, because a key's buckets
//     span at most windowBuckets distinct timestamps and only spilled buckets
//     need more words. A key filling a 10,800-bucket window settles in 12,288
//     words, the eighth rounded up to the allocator's 8 KiB pages. The eighth is
//     the room such a key slides into: it reallocates every windowBuckets/8 new
//     buckets or more, copying what it retains. Compacting into the dropped
//     prefix instead would need the prefix's length, which the 32-byte entry
//     has no room for. A key that retains more words than its window has
//     buckets, because its buckets spill, is bounded by an eighth above what it
//     retains instead.
//
// None of these steps leaves an entry that has just grown past
// entryReallocMinCap words with more than twice the words it holds, which
// prune would right-size straight back.
func grownCapacity(n, windowBuckets int) int {
	if n < growthDoublingMax {
		return max(2*n, 1)
	}
	bound := max(n, windowBuckets)
	return min(n+n/growthDivisor, bound+bound/windowSlackDivisor+1)
}

// The constants of grownCapacity: the length up to which it doubles an array,
// the fraction it grows one by beyond that (1/growthDivisor), and the room it
// leaves above the window (1/windowSlackDivisor).
const (
	growthDoublingMax  = 8
	growthDivisor      = 4
	windowSlackDivisor = 8
)

// countOne adds one event to total. The record methods leave total to it, so
// that a Store counts its event in one place and recounts an entry that
// reached unknownTotal before it returns.
func (e *entry[W]) countOne() { e.total++ }

// exact reports whether total is the number of events the entry retains.
func (e *entry[W]) exact() bool { return e.total < unknownTotal }

// recordOutOfOrder counts an event older than the newest bucket. It increments
// the first word of the event's timestamp that still has room, and creates a
// word in sorted position when the timestamp has none: either because no event
// had landed in it yet, or because every word it already owns is full. Only such
// a new word pays the shift; repeats of an existing bucket cost an increment, so
// a hot key that receives jittered timestamps cannot degrade into a memmove per
// event. A new word in a full array grows it as the in-order path does.
func (e *entry[W]) recordOutOfOrder(l bucketLayout, timestamp int64, windowBuckets int) {
	floor := W(l.floor(timestamp))
	i := e.bisect(e.relativeFloor(l, timestamp))
	for ; i < len(e.buckets) && l.sameBucket(int64(e.buckets[i]), int64(floor)); i++ {
		if !l.full(int64(e.buckets[i])) {
			e.buckets[i]++
			return
		}
	}
	if len(e.buckets) == cap(e.buckets) {
		e.grow(windowBuckets)
	}
	e.buckets = append(e.buckets, 0)
	copy(e.buckets[i+1:], e.buckets[i:])
	e.buckets[i] = floor | 1
}

// firstAlive returns the index of the first bucket that is still alive
// (timestamp > cutoff). Because the slice is sorted, expired buckets form a
// prefix, so the index doubles as the length of that prefix.
//
// Nothing expired and everything expired are answered from the oldest and the
// newest word: both compare unpacked timestamps, which holds at any cutoff,
// including the math.MinInt64 of a cache that has not observed an epoch yet, a
// cutoff older than the base, which Get can hold because it reads its cutoff
// before the lock, and one far past every bucket of a key left idle. Any other
// cutoff lies between two stored timestamps, so cutoff+1 is within the
// entry's reach and the search can take it relative to the base. prune and
// liveCount spell these steps out so that they inline there.
func (e *entry[W]) firstAlive(l bucketLayout, cutoff int64) int {
	floorBase, sinceBase := e.expiry(l, cutoff)
	switch {
	case e.aliveFrom(l, 0, floorBase, sinceBase):
		return 0
	case !e.aliveFrom(l, len(e.buckets)-1, floorBase, sinceBase):
		return len(e.buckets)
	}
	return e.bisect(e.relativeFloor(l, cutoff+1))
}

// aliveFrom reports whether every bucket from index i on is still alive under
// the cutoff expiry returned floorBase and sinceBase for, which holds trivially
// when the entry has no bucket at i. Because buckets are sorted, one word
// answers it: the one at i.
//
// The cutoff moves forward one bucket at a time, so a key stored or read at
// least once per bucket finds at most its oldest bucket expired: nothing on
// every call but the first of a bucket, and the oldest bucket on that one.
// prune and liveCount therefore ask aliveFrom 0 and then 1 before they search
// the entry, which settles almost every call from its first two words, and
// then the newest word, which settles a key left idle for a whole window.
func (e *entry[W]) aliveFrom(l bucketLayout, i int, floorBase W, sinceBase int64) bool {
	return i >= len(e.buckets) || l.offset(int64(e.buckets[i]-floorBase)) > sinceBase
}

// expiry returns the operands with which aliveFrom tests words against cutoff:
// the floor of the base, and how far the cutoff lies after the base. A word's
// offset from the base then exceeds the latter exactly when its bucket is
// alive, wherever the cutoff lies: at the math.MinInt64 of a cache that has not
// observed an epoch yet, before the base for a Get that read it before the
// lock, or far past every bucket of a key left idle. The cutoff is raised to
// lowestCutoff first, which changes no answer, so that the subtraction cannot
// overflow.
//
// Computing both once lets the two or three words prune and liveCount check
// share the arithmetic on the base, which also happens while the first word is
// loaded, usually from memory.
func (e *entry[W]) expiry(l bucketLayout, cutoff int64) (floorBase W, sinceBase int64) {
	base := l.base(e.base)
	return W(l.floor(base)), max(cutoff, lowestCutoff) - base
}

// lowestCutoff lies below every timestamp of every layout, so a cutoff below it
// expires no more than it does, and it lies far enough above math.MinInt64
// that subtracting any timestamp from it cannot overflow.
const lowestCutoff = math.MinInt64 / 2

// retained returns the number of events the entry holds, expired buckets
// included: total, unless the entry holds too many for it to count. Store
// returns it, through recount, which also writes an exact sum back.
func (e *entry[W]) retained(l bucketLayout) int {
	if e.total >= unknownTotal { // !exact, spelled out to fit the inliner's budget.
		return e.recount(l)
	}
	return int(e.total)
}

// recount sums the entry's words for an entry whose total is not exact,
// records the sum as total, which leaves it unknownTotal unless the sum fits
// below, and returns it.
//
// It is kept out of line, and called last, so that the loop stays out of the
// hot paths that only test for unknownTotal: inlined there, it made the
// compiler spill registers on every path.
//
//go:noinline
func (e *entry[W]) recount(l bucketLayout) int {
	sum := sumCounts(l, e.buckets)
	e.total = totalOf(sum)
	return sum
}

// liveCount returns how many of the entry's events are still alive without
// mutating it.
//
// Because total counts the expired prefix too, the live count is both total
// minus the prefix and the sum of the live suffix, and liveCount sums whichever
// of the two is shorter. The prefix is empty or a single bucket for any key
// stored or read since the cutoff last moved, which is the common case and
// aliveFrom settles without a search. A key that was written and then left
// untouched until all of its buckets expired has an empty suffix instead, which
// aliveFrom settles from the newest word, where subtracting its prefix would
// walk WindowSize/Precision buckets. The worst case is half the entry.
//
// An entry whose total is not exact sums its live suffix, whatever its length.
func (e *entry[W]) liveCount(l bucketLayout, cutoff int64) int {
	total := int(e.total)
	floorBase, sinceBase := e.expiry(l, cutoff)
	switch {
	case !e.exact():
		return e.liveCountBySum(l, cutoff)
	case e.aliveFrom(l, 0, floorBase, sinceBase):
		return total
	case e.aliveFrom(l, 1, floorBase, sinceBase):
		return total - l.count(int64(e.buckets[0]))
	case !e.aliveFrom(l, len(e.buckets)-1, floorBase, sinceBase):
		return 0
	}
	firstAlive := e.bisect(e.relativeFloor(l, cutoff+1))
	if expired, alive := firstAlive, len(e.buckets)-firstAlive; alive < expired {
		return sumCounts(l, e.buckets[firstAlive:])
	}
	return total - sumCounts(l, e.buckets[:firstAlive])
}

// countIfAllAlive returns total and true when the entry's total is exact and
// none of its buckets has expired under cutoff, which is liveCount's answer on
// a key stored or read since the cutoff last moved. It is small enough to
// inline into shard.count, so that the common Get settles without a call and
// only the others pay for liveCount.
func (e *entry[W]) countIfAllAlive(l bucketLayout, cutoff int64) (int, bool) {
	if len(e.buckets) == 0 || e.total >= unknownTotal {
		return 0, false
	}
	base := l.base(e.base)
	return int(e.total), l.offset(int64(e.buckets[0]-W(l.floor(base)))) > max(cutoff, lowestCutoff)-base
}

// liveCountBySum is liveCount for an entry whose total is not exact.
func (e *entry[W]) liveCountBySum(l bucketLayout, cutoff int64) int {
	return sumCounts(l, e.buckets[e.firstAlive(l, cutoff):])
}

// sumCounts returns the number of events held in words.
func sumCounts[W word](l bucketLayout, words []W) int {
	sum := 0
	for _, w := range words {
		sum += l.count(int64(w))
	}
	return sum
}

// relativeFloor returns the floor of the entry's base and the floor of target
// taken relative to it, the operands of bisect. target must lie within the
// entry's reach, at or after the base and at most maxOffset after it, where
// taken relative to the base it would wrap around the word; firstAlive shows
// how its callers ensure it, and recordOutOfOrder passes a timestamp it is
// about to record.
func (e *entry[W]) relativeFloor(l bucketLayout, target int64) (floorBase, floor W) {
	floorBase = W(l.floor(l.base(e.base)))
	return floorBase, W(l.floor(target)) - floorBase
}

// bisect returns the index of the first word that, taken relative to
// floorBase, is at least floor, or len when there is none: the first bucket
// with a timestamp at or after the one floor is the relative floor of. Words
// taken relative to the base order as their timestamps do across the wrap of
// their low bits, so the search never unpacks a bucket.
//
// It is hand-rolled rather than delegating to slices.BinarySearchFunc, and kept
// apart from relativeFloor, so that both stay within the inliner's budget:
// every read and write of an entry goes through them, and the call overhead
// dominates for the short slices that a bounded window produces.
func (e *entry[W]) bisect(floorBase, floor W) int {
	low, high := 0, len(e.buckets)
	for low < high {
		mid := int(uint(low+high) >> 1)
		if e.buckets[mid]-floorBase < floor {
			low = mid + 1
		} else {
			high = mid
		}
	}
	return low
}

// prune drops every bucket that is no longer alive (timestamp <= cutoff) and
// discounts its events from total, unless total is not exact, which the next
// Store recounts. A fully expired entry keeps its small backing array: it is
// about to be refilled by the Store that triggered the prune, and dropping it
// would make every re-store of an idle key allocate.
//
// Surviving buckets are kept in one of three ways, cheapest applicable first:
//
//   - Right-sizing, when the backing array is much larger than the survivors:
//     they are copied into an exact-fit slice so the large array is collected
//     instead of being pinned by a re-slice.
//   - A copy to the front, for a survivor run of at most pruneCopyMaxLen:
//     the entry keeps the array it filled instead of regrowing from its
//     survivors (see pruneCopyMaxLen).
//   - A forward re-slice, for a long survivor run: dropping the prefix costs
//     nothing per call, and the next new bucket that finds the array full moves
//     the survivors to a new one (see grow), copying only them.
func (e *entry[W]) prune(l bucketLayout, cutoff int64) {
	var firstAlive int
	floorBase, sinceBase := e.expiry(l, cutoff)
	switch {
	case e.aliveFrom(l, 0, floorBase, sinceBase):
		return
	case e.aliveFrom(l, 1, floorBase, sinceBase):
		firstAlive = 1
	case !e.aliveFrom(l, len(e.buckets)-1, floorBase, sinceBase):
		firstAlive = len(e.buckets)
	default:
		firstAlive = e.bisect(e.relativeFloor(l, cutoff+1))
	}
	if firstAlive == len(e.buckets) {
		e.total = 0
		if shouldRightSize(cap(e.buckets), 0) {
			e.buckets = nil
		} else {
			e.buckets = e.buckets[:0]
		}
		return
	}
	if e.exact() {
		e.total -= uint32(sumCounts(l, e.buckets[:firstAlive])) //nolint:gosec // at most total, a uint32.
	}

	alive := e.buckets[firstAlive:]
	if shouldRightSize(cap(e.buckets), len(alive)) {
		e.buckets = append([]W(nil), alive...)
		return
	}
	if len(alive) <= pruneCopyMaxLen {
		e.buckets = e.buckets[:copy(e.buckets, alive)]
		return
	}
	e.buckets = alive
}

// totalOf returns the entry total for events retained events.
func totalOf(events int) uint32 {
	return uint32(min(events, unknownTotal)) //nolint:gosec // clamped below the uint32 range.
}

// pruneCopyMaxLen is the survivor count up to which prune shifts the survivors
// to the front of the backing array instead of re-slicing forward.
//
// Shifting costs a memmove of the survivors on every prune that drops a bucket,
// and keeps the array the entry filled. Re-slicing costs nothing then, but
// gives up the room before the survivors, so the entry moves to a new array,
// sized by grownCapacity from what it retains, once it has filled the room at
// the end.
//
// The value dates from append's growth: append doubled a re-sliced array of
// fewer than 256 elements, which tripped the right-sizing rule (capacity > 2x
// live) on the next prune, so re-slicing reallocated on nearly every prune.
// grownCapacity removes that churn, and with one new bucket per Store
// re-slicing is now faster from about 80 buckets on (BenchmarkPruneCopyThreshold:
// 28.2 against 31.3 ns/op at 80 buckets, 27.8 against 37.0 at 200). It holds
// more memory, though: a key sliding with 180 buckets costs 1,011 bytes in
// BenchmarkMemoryWorkloadSliding re-sliced and 883 shifted, and only the
// re-sliced one allocates while it slides. The threshold stays at 256 for the
// memory.
const pruneCopyMaxLen = 256

func shouldRightSize(capacity, liveLen int) bool {
	return capacity > entryReallocMinCap && capacity > 2*liveLen
}
