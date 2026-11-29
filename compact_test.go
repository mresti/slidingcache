package slidingcache

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
	"unsafe"
)

// compactTestLayouts returns the compact layouts the differential tests force
// for cfg: the one New picks, the widest block, whose 4-bit digits carry into a
// second word after 15 events, and 1-second blocks, whose 16-bit digits rarely
// carry but whose directory has a word per second. Each is left out where it
// does not reach the window.
func compactTestLayouts(cfg Config) []bucketLayout {
	window := int64(cfg.WindowSize / time.Second)
	var layouts []bucketLayout
	if layout, ok := cfg.compactLayout(); ok {
		layouts = append(layouts, layout)
	}
	for _, blockShift := range []uint{compactWordBits - minCompactDigitBits, 0} {
		if layout := newCompactLayout(cfg.countBits(), blockShift); layout.compactReaches(window) {
			layouts = append(layouts, layout)
		}
	}
	return layouts
}

// compactBucket is one bucket of a compact entry: its timestamp and its count.
type compactBucket struct {
	second int64
	count  int64
}

// decodeCompact returns the buckets of e, oldest first, and fails the test when
// its arena breaks an invariant of compactEntry: a directory that does not add
// up to the data, an empty oldest or newest block, a run whose leading digit is
// 0, or buckets out of order.
func decodeCompact(t *testing.T, l bucketLayout, e *compactEntry) []compactBucket {
	t.Helper()
	if e.empty() {
		return nil
	}
	data, dir := e.data(), e.dir()
	words := 0
	for _, n := range dir {
		words += int(n)
	}
	if words != len(data) || dir[0] == 0 || dir[len(dir)-1] == 0 {
		t.Fatalf("directory %v does not cover %d data words with a non-empty block at each end", dir, len(data))
	}
	var buckets []compactBucket
	oldest := e.blockOf(l, e.buckets[0])
	i := 0
	for k, n := range dir {
		for end := i + int(n); i < end; {
			first := data[i]
			if first&l.digitMask() == 0 {
				t.Fatalf("run at data index %d starts with a 0 digit: %v", i, data)
			}
			count := int64(0)
			for ; i < end && data[i]>>l.countBits == first>>l.countBits; i++ {
				count = count<<l.countBits | int64(data[i]&l.digitMask())
			}
			second := timeOf(l, oldest+int64(k), first)
			if len(buckets) > 0 && second <= buckets[len(buckets)-1].second {
				t.Fatalf("bucket %d at %d follows one at %d", len(buckets), second, buckets[len(buckets)-1].second)
			}
			buckets = append(buckets, compactBucket{second, count})
		}
	}
	return buckets
}

// encodeCompact returns a compact entry, decoded against base, holding buckets,
// which are in order, in an arena that fits them exactly.
func encodeCompact(l bucketLayout, base int32, buckets []compactBucket) *compactEntry {
	shift := l.blockShift()
	oldest, newest := buckets[0].second>>shift, buckets[len(buckets)-1].second>>shift
	dir := make([]uint16, newest-oldest+1)
	arena := []uint16{uint16(oldest), uint16(len(dir))}
	total := int64(0)
	for _, b := range buckets {
		var digits []uint16
		for n := b.count; n > 0; n >>= l.countBits {
			digits = append([]uint16{l.offsetWord(b.second) | uint16(n&int64(l.maxCount))}, digits...)
		}
		arena = append(arena, digits...)
		dir[b.second>>shift-oldest] += uint16(len(digits))
		total += b.count
	}
	data := len(arena)
	arena = append(arena, dir...)
	return &compactEntry{buckets: arena[:data:len(arena)], total: totalOf(int(total)), base: base}
}

// compactEntryOf returns the compact entry of key in c, which holds compact
// shards, keyed by the key string or by its fingerprint.
func compactEntryOf(t *testing.T, c *Cache, key string) (*compactEntry, bucketLayout) {
	t.Helper()
	var e *entry[uint16]
	var ok bool
	switch {
	case c.compactShards != nil:
		e, ok = c.compactShards[c.shardIndex(key)].keys[key]
	case c.fingerprinted != nil && c.fingerprinted.compact != nil:
		fp, i := c.fingerprintRoute(key)
		e, ok = c.fingerprinted.compact[i].keys[fp]
	default:
		t.Fatalf("cache with %s holds no compact shards", c.describe())
	}
	if !ok {
		t.Fatalf("key %q not held", key)
	}
	return asCompact(e), c.layout
}

// forEachCompactEntry calls visit with every entry of the compact shards of c,
// in either key mode.
func forEachCompactEntry(c *Cache, visit func(l bucketLayout, e *compactEntry)) {
	for _, s := range c.compactShards {
		visitCompactEntries(&s.shard, visit)
	}
	if f := c.fingerprinted; f != nil {
		for _, s := range f.compact {
			visitCompactEntries(&s.shard, visit)
		}
	}
}

func visitCompactEntries[K shardKey](s *shard[uint16, K], visit func(l bucketLayout, e *compactEntry)) {
	for _, e := range s.keys {
		visit(s.layout, asCompact(e))
	}
}

func holdsCompactShards(c *Cache) bool {
	return c.compactShards != nil || c.fingerprinted != nil && c.fingerprinted.compact != nil
}

func newCompactTestCache(t *testing.T, cfg Config, layout bucketLayout) *Cache {
	t.Helper()
	c := newTestCacheWithLayout(t, cfg, layout)
	if !holdsCompactShards(c) {
		t.Fatalf("layout %+v did not build compact shards", layout)
	}
	return c
}

// newCompactTestCachesInBothKeyModes returns a cache of cfg for every layout of
// compactTestLayouts, first with keys held as strings, then fingerprinted.
func newCompactTestCachesInBothKeyModes(t *testing.T, cfg Config) []*Cache {
	t.Helper()
	var caches []*Cache
	for _, fingerprintKeys := range []bool{false, true} {
		cfg.FingerprintKeys = fingerprintKeys
		for _, layout := range compactTestLayouts(cfg) {
			caches = append(caches, newCompactTestCache(t, cfg, layout))
		}
	}
	return caches
}

// inBothKeyModes runs test on cfg as two subtests, with keys held as strings
// and with Config.FingerprintKeys.
func inBothKeyModes(t *testing.T, cfg Config, test func(t *testing.T, cfg Config)) {
	t.Helper()
	for _, fingerprintKeys := range []bool{false, true} {
		cfg.FingerprintKeys = fingerprintKeys
		t.Run(fmt.Sprintf("fingerprint=%t", fingerprintKeys), func(t *testing.T) { test(t, cfg) })
	}
}

func compactWindowConfig(window int64) Config {
	return Config{Precision: time.Second, WindowSize: time.Duration(window) * time.Second, EpochUnit: EpochInSeconds}
}

// TestCompactEntrySharesTheLayoutOfEntry pins what the cast between the two
// relies on: compactEntry has the size and the field offsets of entry[uint16],
// which keeps the 32-byte size class of every other entry.
func TestCompactEntrySharesTheLayoutOfEntry(t *testing.T) {
	var c compactEntry
	var e entry[uint16]
	if unsafe.Sizeof(c) != unsafe.Sizeof(e) || unsafe.Sizeof(c) != 32 {
		t.Fatalf("compactEntry is %d bytes and entry[uint16] %d, want 32 both", unsafe.Sizeof(c), unsafe.Sizeof(e))
	}
	if unsafe.Offsetof(c.buckets) != unsafe.Offsetof(e.buckets) ||
		unsafe.Offsetof(c.total) != unsafe.Offsetof(e.total) ||
		unsafe.Offsetof(c.base) != unsafe.Offsetof(e.base) {
		t.Fatal("compactEntry and entry[uint16] lay out their fields differently")
	}
}

// TestCompactCountTakesOneWordPerDigit stores up to 262,144 events in one
// bucket of the production layout, a 3-hour window in blocks of 1,024 s and
// 6-bit digits, and checks the words the bucket takes on both sides of every
// digit boundary: 1 below 64, 2 below 4,096, 3 below 262,144, 4 from there.
func TestCompactCountTakesOneWordPerDigit(t *testing.T) {
	cfg := compactWindowConfig(3 * 3600)
	layout, ok := cfg.compactLayout()
	if !ok || layout.blockShift() != 10 || layout.countBits != 6 {
		t.Fatalf("layout = %+v, want blocks of 1,024 s and 6-bit digits", layout)
	}
	inBothKeyModes(t, cfg, func(t *testing.T, cfg Config) {
		wantWords := map[int]int{1: 1, 63: 1, 64: 2, 4_095: 2, 4_096: 3, 262_143: 3, 262_144: 4}
		c := newTestCache(t, cfg)
		const second = 1_700_000_000
		for events := 1; events <= 262_144; events++ {
			if got := c.Store(second, "hot"); got != events {
				t.Fatalf("Store %d = %d", events, got)
			}
			want, check := wantWords[events]
			if !check {
				continue
			}
			e, l := compactEntryOf(t, c, "hot")
			if got := decodeCompact(t, l, e); len(got) != 1 || got[0] != (compactBucket{second, int64(events)}) {
				t.Fatalf("after %d events: buckets %v", events, got)
			}
			if got := len(e.data()); got != want {
				t.Fatalf("%d events take %d words, want %d", events, got, want)
			}
			if got := c.Get(second, "hot"); got != events {
				t.Fatalf("Get after %d events = %d", events, got)
			}
		}
	})
}

// TestCompactDigitsCarry counts events into the newest bucket and into an older
// one of the same block, with 4-bit digits: each carry that fills every digit
// gives the bucket one more leading digit, in the newest bucket and in the
// middle of the arena alike.
func TestCompactDigitsCarry(t *testing.T) {
	cfg := compactWindowConfig(300)
	layout := newCompactLayout(cfg.countBits(), compactWordBits-minCompactDigitBits)
	inBothKeyModes(t, cfg, func(t *testing.T, cfg Config) {
		wantDigits := map[int]int{15: 1, 16: 2, 255: 2, 256: 3, 4_095: 3, 4_096: 4}
		for _, newest := range []bool{true, false} {
			t.Run(fmt.Sprintf("newest=%t", newest), func(t *testing.T) {
				c := newCompactTestCache(t, cfg, layout)
				const second = 1_700_000_000 &^ (1<<12 - 1)
				want := []compactBucket{{second + 10, 0}}
				if !newest {
					c.Store(second+11, "k")
					want = append(want, compactBucket{second + 11, 1})
				}
				for events := 1; events <= 4_096; events++ {
					if got, wantRetained := c.Store(second+10, "k"), events+len(want)-1; got != wantRetained {
						t.Fatalf("Store %d = %d, want %d", events, got, wantRetained)
					}
					digits, check := wantDigits[events]
					if !check {
						continue
					}
					want[0].count = int64(events)
					e, l := compactEntryOf(t, c, "k")
					if got := decodeCompact(t, l, e); fmt.Sprint(got) != fmt.Sprint(want) {
						t.Fatalf("after %d events: buckets %v, want %v", events, got, want)
					}
					if got := len(e.data()) - len(want) + 1; got != digits {
						t.Fatalf("%d events take %d digits, want %d", events, got, digits)
					}
				}
			})
		}
	})
}

// TestCompactBlocksComeAndGo records buckets in blocks with empty ones between
// them, then an older block, and expires the oldest buckets: the directory
// keeps a slot per block in between, and pruning drops the expired blocks and
// the empty ones they leave at the front.
func TestCompactBlocksComeAndGo(t *testing.T) {
	const window = 3 * 3600
	inBothKeyModes(t, compactWindowConfig(window), func(t *testing.T, cfg Config) {
		c := newTestCache(t, cfg)
		origin := int64(1_700_000_000) &^ (1<<10 - 1)
		for _, second := range []int64{origin + 5, origin + 3_000, origin + 5_000} {
			c.Store(second, "k")
		}
		e, l := compactEntryOf(t, c, "k")
		if got := fmt.Sprint(e.dir()); got != "[1 0 1 0 1]" {
			t.Fatalf("directory = %s, want a slot per block from the first to the third", got)
		}

		c.Store(origin-2_000, "k")
		if got := fmt.Sprint(e.dir()); got != "[1 0 1 0 1 0 1]" || e.blockOf(l, e.buckets[0]) != (origin-2_000)>>10 {
			t.Fatalf("directory = %s from block %d, want two older blocks", got, e.blockOf(l, e.buckets[0]))
		}

		mark := origin + window + 100
		if got := c.Store(mark, "k"); got != 3 {
			t.Fatalf("Store expiring the two oldest = %d, want 3", got)
		}
		want := []compactBucket{{origin + 3_000, 1}, {origin + 5_000, 1}, {mark, 1}}
		if got := decodeCompact(t, l, e); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("buckets = %v, want %v", got, want)
		}
		first, blocks := (origin+3_000)>>10, int(mark>>10-(origin+3_000)>>10+1)
		if got := e.blockOf(l, e.buckets[0]); got != first || e.blocks() != blocks {
			t.Fatalf("blocks %d from %d, want %d from %d", e.blocks(), got, blocks, first)
		}
	})
}

// TestCompactKeyIdleForAWindowRestarts stores into a key all of whose buckets
// have expired: a small arena restarts in place, a large one is given back.
func TestCompactKeyIdleForAWindowRestarts(t *testing.T) {
	const window = 300
	inBothKeyModes(t, compactWindowConfig(window), func(t *testing.T, cfg Config) {
		for _, buckets := range []int{3, 200} {
			t.Run(fmt.Sprint(buckets), func(t *testing.T) {
				c := newTestCache(t, cfg)
				const origin = 1_700_000_000
				for second := range int64(buckets) {
					c.Store(origin+second, "idle")
				}
				e, l := compactEntryOf(t, c, "idle")
				array, capBefore := &e.buckets[0], cap(e.buckets)

				now := origin + int64(buckets) + window
				if got := c.Store(now, "idle"); got != 1 {
					t.Fatalf("Store after a whole idle window = %d, want 1", got)
				}
				if got := decodeCompact(t, l, e); len(got) != 1 || got[0] != (compactBucket{now, 1}) {
					t.Fatalf("buckets = %v, want the new one only", got)
				}
				kept := &e.buckets[0] == array && cap(e.buckets) == capBefore
				if got := (&compactEntry{}).liveCount(l, now); got != 0 {
					t.Fatalf("liveCount of an emptied entry = %d, want 0", got)
				}
				if wantKept := capBefore <= entryReallocMinCap; kept != wantKept {
					t.Fatalf("array of %d words kept = %t, want %t", capBefore, kept, wantKept)
				}
			})
		}
	})
}

// TestCompactIdleKeyFarBehindTheCutoff is TestIdleKeyFarBehindTheCutoff for
// every compact layout, with gaps that also wrap the 16-bit block ids exactly:
// the idle key's words still decode from its own base.
func TestCompactIdleKeyFarBehindTheCutoff(t *testing.T) {
	const window = 3 * 3600
	cfg := compactWindowConfig(window)
	inBothKeyModes(t, cfg, func(t *testing.T, cfg Config) {
		for _, layout := range compactTestLayouts(cfg) {
			wrap := int64(1) << (16 + layout.blockShift())
			for _, gap := range []int64{window + 1, wrap - window, wrap, wrap + 1, 1 << 36} {
				t.Run(fmt.Sprintf("blockShift=%d/gap=%d", layout.blockShift(), gap), func(t *testing.T) {
					c := newCompactTestCache(t, cfg, layout)
					const origin = 1_700_000_000
					for second := range int64(200) {
						c.Store(origin+second, "idle")
						c.Store(origin+second, "swept")
					}
					now := origin + 200 + gap + window
					if got := c.Store(now, "mark"); got != 1 {
						t.Fatalf("Store moving the mark = %d, want 1", got)
					}
					if got := c.Get(now, "idle"); got != 0 {
						t.Fatalf("Get of the idle key = %d, want 0", got)
					}
					if got := c.Store(now-1, "idle"); got != 1 {
						t.Fatalf("Store on the idle key = %d, want 1", got)
					}
					c.sweep()
					if got := c.retainedEvents("swept"); got != -1 {
						t.Fatalf("key left idle retains %d events after a sweep, want it removed", got)
					}
					if got := c.Get(now, "idle"); got != 1 {
						t.Fatalf("Get after the sweep = %d, want 1", got)
					}
				})
			}
		}
	})
}

// TestCompactStaleCutoffReadsTheEntryFromItsOwnBase is
// TestStaleCutoffReadsTheEntryFromItsOwnBase for every compact layout.
func TestCompactStaleCutoffReadsTheEntryFromItsOwnBase(t *testing.T) {
	cfg := compactWindowConfig(3 * 3600)
	for _, layout := range compactTestLayouts(cfg) {
		const newCutoff = 1_700_000_000
		buckets := make([]compactBucket, 100)
		for i := range buckets {
			buckets[i] = compactBucket{newCutoff + 1 + int64(i)*37, 1}
		}
		e := encodeCompact(layout, layout.baseFor(newCutoff), buckets)
		before := append([]uint16(nil), e.buckets...)
		for _, stale := range []int64{newCutoff - 1, newCutoff - 1_000_000, math.MinInt64 + 1, math.MinInt64} {
			if got := e.liveCount(layout, stale); got != 100 {
				t.Fatalf("blockShift %d: liveCount(%d) = %d, want 100", layout.blockShift(), stale, got)
			}
			e.prune(layout, stale)
			if fmt.Sprint(e.buckets) != fmt.Sprint(before) || e.total != 100 {
				t.Fatalf("blockShift %d: prune(%d) changed the entry", layout.blockShift(), stale)
			}
		}
	}
}

// TestCompactTotalBeyondTheExactRange is TestTotalBeyondTheExactRange for the
// compact encoding, whose bucket holds the whole count in a run of digits: Get
// and Store sum the runs while the total is not exact, and the Store that
// prunes the heavy bucket records the exact total again.
func TestCompactTotalBeyondTheExactRange(t *testing.T) {
	cfg := compactWindowConfig(300)
	inBothKeyModes(t, cfg, func(t *testing.T, cfg Config) {
		for _, layout := range compactTestLayouts(cfg) {
			t.Run(fmt.Sprint(layout.blockShift()), func(t *testing.T) {
				c := newCompactTestCache(t, cfg, layout)
				const origin = 1_700_000_000
				c.Store(origin+3, "big")
				c.Store(origin+3, "mark")
				heavy := int64(unknownTotal) + 12_345
				e := encodeCompact(
					layout,
					layout.baseFor(c.cutoff()),
					[]compactBucket{{origin, heavy}, {origin + 3, 1}},
				)
				c.keyedShardOf("big").put(e)

				if got := c.Get(origin+3, "big"); got != int(heavy)+1 {
					t.Fatalf("Get = %d, want %d", got, heavy+1)
				}
				if got := c.Store(origin+3, "big"); got != int(heavy)+2 || e.total != unknownTotal {
					t.Fatalf("Store = %d with total %d, want %d with unknownTotal", got, e.total, heavy+2)
				}
				c.Store(origin+300, "mark")
				if got := c.Get(origin+300, "big"); got != 2 {
					t.Fatalf("Get once the heavy bucket expired = %d, want 2", got)
				}
				if got := c.Store(origin+301, "big"); got != 3 || e.total != 3 {
					t.Fatalf("Store once the heavy bucket expired = %d with total %d, want 3 both", got, e.total)
				}
			})
		}
	})
}

// TestCompactRecountsAtUnknownTotal is TestStoreRecountsAtUnknownTotal for the
// compact encoding: the event that takes the total to unknownTotal is counted
// and returned by summing the runs, and so is every later one.
func TestCompactRecountsAtUnknownTotal(t *testing.T) {
	cfg := compactWindowConfig(300)
	layout, _ := cfg.compactLayout()
	inBothKeyModes(t, cfg, func(t *testing.T, cfg Config) {
		c := newCompactTestCache(t, cfg, layout)
		const second = 1_700_000_000
		c.Store(second, "mark")
		e := encodeCompact(layout, layout.baseFor(c.cutoff()), []compactBucket{{second, unknownTotal - 1}})
		c.keyedShardOf("big").put(e)
		for i := range 3 {
			if got, want := c.Store(second, "big"), unknownTotal+i; got != want || e.total != unknownTotal {
				t.Fatalf("Store %d = %d with total %d, want %d with unknownTotal", i, got, e.total, want)
			}
		}
		if got, want := c.Get(second, "big"), unknownTotal+2; got != want {
			t.Fatalf("Get = %d, want %d", got, want)
		}
	})
}

// TestCompactAgreesOnHeavyShuffledKeys replays shuffled traffic over a few
// long-lived keys, with bursts deep into multi-digit counts, slides by whole
// windows and sweeps, on New's cache, on every compact layout in both key modes
// and on the 4-byte layout, against the reference model, and checks the arenas'
// invariants at the end.
func TestCompactAgreesOnHeavyShuffledKeys(t *testing.T) {
	for _, window := range []int64{300, 3_600, 3 * 3_600} {
		t.Run(fmt.Sprint(window), func(t *testing.T) {
			cfg := compactWindowConfig(window)
			caches := []*Cache{newTestCache(t, cfg), newTestCacheWithLayout(t, cfg, cfg.bucketLayout())}
			caches = append(caches, newCompactTestCachesInBothKeyModes(t, cfg)...)
			model := newWindowModel(1, window, cfg.bucketLayout())
			replayHeavyShuffledTraffic(t, rand.New(rand.NewPCG(uint64(window), 7)), window, caches, model)
			requireCachesAgreeOnRetention(t, -1, caches)
			for _, c := range caches {
				forEachCompactEntry(c, func(l bucketLayout, e *compactEntry) { decodeCompact(t, l, e) })
			}
		})
	}
}

func replayHeavyShuffledTraffic(t *testing.T, r *rand.Rand, window int64, caches []*Cache, model *windowModel) {
	t.Helper()
	now := int64(1_700_000_000)
	for step := range 50_000 {
		key := differentialKey(r.IntN(differentialKeys))
		second := now
		switch r.IntN(10) {
		case 0, 1, 2:
			second = now - r.Int64N(window+5)
		case 3:
			now += r.Int64N(window / 4)
		case 4:
			now++
		}
		switch r.IntN(1000) {
		case 0, 1, 2, 3, 4:
			now += window * (1 + r.Int64N(3))
		case 5:
			for _, c := range caches {
				c.sweep()
			}
		}
		if r.IntN(4) == 0 {
			want := model.get(second, key)
			for i, c := range caches {
				if got := c.Get(second, key); got != want {
					t.Fatalf("step %d cache %d: Get(%d, %s) = %d, want %d", step, i, second, key, got, want)
				}
			}
			continue
		}
		repeat := 1
		if r.IntN(100) == 0 {
			repeat = 1 + r.IntN(5_000)
		}
		first := model.storeBurst(second, key, repeat)
		for event := range repeat {
			want := first
			if first != LateEvent {
				want += event
			}
			for i, c := range caches {
				if got := c.Store(second, key); got != want {
					t.Fatalf("step %d cache %d: Store(%d, %s) = %d, want %d", step, i, second, key, got, want)
				}
			}
		}
		if step%64 == 0 {
			model.forgetExpired()
		}
	}
}

// storeBurst records n events at epoch for key, as n calls of store would, and
// returns what the first of them returns: each later one returns one more, or
// LateEvent as well.
func (m *windowModel) storeBurst(epoch int64, key string, n int) int {
	first := m.store(epoch, key)
	if first != LateEvent {
		for range n - 1 {
			m.events[key] = append(m.events[key], m.bucket(epoch))
		}
	}
	return first
}

// forgetExpired drops the model's expired events, which no later call can
// count again: the mark never moves back.
func (m *windowModel) forgetExpired() {
	for key, events := range m.events {
		m.events[key] = slices.DeleteFunc(events, func(timestamp int64) bool { return !m.alive(timestamp) })
	}
}

// TestCompactAgreesOnLongSlidingKeys slides keys of 700 buckets through three
// windows, with a share of the events out of order, a few bursts, rounds that
// leave a key idle, reads at past epochs, sweeps and a jump past a whole
// window, on every compact layout in both key modes and on the 4-byte layout,
// which must return the same on every call: the
// keys outgrow the survivors prune copies to the front, so they also take the
// paths that re-slice and regrow their arrays.
func TestCompactAgreesOnLongSlidingKeys(t *testing.T) {
	const (
		window  = 3 * 3_600
		buckets = 700
		keys    = 4
	)
	cfg := compactWindowConfig(window)
	caches := []*Cache{newTestCacheWithLayout(t, cfg, cfg.bucketLayout())}
	caches = append(caches, newCompactTestCachesInBothKeyModes(t, cfg)...)
	r := rand.New(rand.NewPCG(buckets, window))
	now := int64(1_700_000_000)
	requireAgreement := func(round int, op string, results func(c *Cache) int) {
		t.Helper()
		want := results(caches[0])
		for i, c := range caches[1:] {
			if got := results(c); got != want {
				t.Fatalf("round %d, cache %d: %s = %d, want %d", round, i+1, op, got, want)
			}
		}
	}
	for round := range 3 * buckets {
		now += window / buckets
		if round == 2*buckets {
			now += window + 17
		}
		for k := range keys {
			key := differentialKey(k)
			second := now
			if r.IntN(10) < 3 {
				second -= 1 + r.Int64N(window/2)
			}
			events := 1
			switch r.IntN(100) {
			case 0:
				events = 70 + r.IntN(5_000)
			case 1, 2, 3, 4, 5, 6, 7, 8, 9, 10:
				events = 0 // left idle while its oldest buckets expire.
			}
			for range events {
				requireAgreement(round, fmt.Sprintf("Store(%d, %s)", second, key), func(c *Cache) int {
					return c.Store(second, key)
				})
			}
			past := now - r.Int64N(window)
			requireAgreement(round, fmt.Sprintf("Get(%d, %s)", past, key), func(c *Cache) int {
				return c.Get(past, key)
			})
		}
		if round%(buckets/3) == 0 {
			for _, c := range caches {
				c.sweep()
			}
		}
	}
	requireCachesAgreeOnRetention(t, -1, caches)
	if _, words, _ := caches[1].retainedOf(differentialKey(0)); words <= compactCopyMaxLen {
		t.Fatalf("key retains %d words, want more than the %d prune copies", words, compactCopyMaxLen)
	}
}
