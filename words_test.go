package slidingcache

import (
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
	"time"
	"unsafe"
)

// TestNewPicksWordWidthFromTheWindow pins the selection rule on both sides of
// every limit it draws: 4-byte words with the widest count the window leaves,
// up to the window at which the count would drop below minNarrowCountBits, and
// 8-byte words past it or at a CountBits whose base is too coarse for them.
// Where 4-byte words fit, compact words replace them, in the smallest block the
// window fills at most 16 times, up to the window whose block would leave
// digits of fewer than 4 bits or whose base is too coarse for a block id to
// reach; a fingerprinting cache keeps the 4-byte words. The limits count
// seconds whatever the Precision.
func TestNewPicksWordWidthFromTheWindow(t *testing.T) {
	const noBlock = -1
	cases := []struct {
		countBits     int
		precision     time.Duration
		windowSeconds int64
		fingerprint   bool
		wantBlock     int  // the compact block shift, or noBlock.
		wantCountBits uint // without a block: 0 for 8-byte words.
	}{
		{0, time.Second, 1, false, 0, 0},
		{0, time.Second, 16, false, 0, 0},
		{0, time.Second, 17, false, 1, 0},
		{0, time.Second, 8_703, false, 9, 0},
		{0, time.Second, 8_704, false, 10, 0},
		{0, time.Second, 10_800, false, 10, 0}, // 3 hours.
		{0, time.Second, 69_631, false, 12, 0},
		{0, time.Second, 69_632, false, noBlock, 15},
		{0, time.Second, 126_977, false, noBlock, 15},
		{0, time.Second, 126_978, false, noBlock, 14},
		{0, time.Second, 1_044_481, false, noBlock, 12},
		{0, time.Second, 1_044_482, false, noBlock, 0},
		{0, time.Second, 1, true, noBlock, 20},
		{0, time.Second, 10_800, true, noBlock, 18},
		{0, time.Minute, 3_600, false, 8, 0},
		{0, time.Minute, 86_400, false, noBlock, 15}, // a day at one-minute buckets.
		{0, time.Minute, 1_044_480, false, noBlock, 12},
		{0, time.Minute, 1_044_540, false, noBlock, 0},
		{8, time.Second, 1, false, noBlock, 0},
		{8, time.Second, 10_800, false, noBlock, 0}, // a block id would reach, but 4-byte words do not fit.
		{11, time.Second, 1, false, noBlock, 0},
		{12, time.Second, 1, false, noBlock, 12},
		{12, time.Second, 2, false, noBlock, 0},
		{12, time.Second, 544, false, noBlock, 0},
		{13, time.Second, 271, false, noBlock, 12},
		{13, time.Second, 272, false, 5, 0},
		{13, time.Second, 524_289, false, noBlock, 12},
		{13, time.Second, 524_290, false, noBlock, 0},
		{16, time.Second, 196_609, false, noBlock, 14},
		{16, time.Second, 196_610, false, noBlock, 13},
		{24, time.Second, 257, false, 4, 0},
		{24, time.Second, 257, true, noBlock, 23},
		{24, time.Second, 130_817, false, noBlock, 15},
		{24, time.Second, 130_818, false, noBlock, 14},
		{24, time.Second, 1_048_321, false, noBlock, 12},
		{24, time.Second, 1_048_322, false, noBlock, 0},
	}
	for _, tc := range cases {
		name := fmt.Sprintf("countBits=%d/precision=%s/window=%ds/fingerprint=%t",
			tc.countBits, tc.precision, tc.windowSeconds, tc.fingerprint)
		t.Run(name, func(t *testing.T) {
			c := newTestCache(t, Config{
				Precision:       tc.precision,
				WindowSize:      time.Duration(tc.windowSeconds) * time.Second,
				CountBits:       tc.countBits,
				FingerprintKeys: tc.fingerprint,
			})

			countBits := Config{CountBits: tc.countBits}.countBits()
			want := newWideLayout(countBits)
			switch {
			case tc.wantBlock != noBlock:
				want = newCompactLayout(countBits, uint(tc.wantBlock))
			case tc.wantCountBits != 0:
				want = newNarrowLayout(countBits, tc.wantCountBits)
			}
			if c.layout != want {
				t.Fatalf("layout = %+v, want %+v", c.layout, want)
			}
			requireShardsOfLayout(t, c)
			if fingerprinted := c.fingerprinted != nil; fingerprinted != tc.fingerprint {
				t.Fatalf("fingerprinted shards set = %t, want %t", fingerprinted, tc.fingerprint)
			}
			if !layoutFitsWindow(c.layout, tc.windowSeconds) {
				t.Fatalf("picked a layout %+v that does not fit the window", c.layout)
			}
		})
	}
}

// requireShardsOfLayout fails the test unless c holds exactly one set of
// shards, of the width its layout calls for.
func requireShardsOfLayout(t *testing.T, c *Cache) {
	t.Helper()
	compact, narrow, wide := c.compactShards != nil, c.narrowShards != nil, c.wide != nil
	if f := c.fingerprinted; f != nil {
		narrow, wide = narrow || f.narrow != nil, wide || f.wide != nil
	}
	wantCompact := c.layout.fitsCompactWords()
	wantNarrow := !wantCompact && c.layout.fitsNarrowWords()
	if compact != wantCompact || narrow != wantNarrow || wide == (wantCompact || wantNarrow) {
		t.Fatalf("2-byte shards set = %t, 4-byte %t, 8-byte %t, fingerprinted %t, for layout %+v",
			compact, narrow, wide, c.fingerprinted != nil, c.layout)
	}
}

// TestEntryFitsThe32ByteSizeClass pins the size that keeps a key with a single
// bucket as cheap as before 4-byte words: the slice header, the total and the
// base fill one 32-byte allocation at both widths.
func TestEntryFitsThe32ByteSizeClass(t *testing.T) {
	if got := unsafe.Sizeof(entry[uint32]{}); got != 32 {
		t.Fatalf("entry[uint32] is %d bytes, want 32", got)
	}
	if got := unsafe.Sizeof(entry[uint64]{}); got != 32 {
		t.Fatalf("entry[uint64] is %d bytes, want 32", got)
	}
}

// differentialCase is one configuration TestWordWidthsAgreeOnEveryCall runs: the
// cache New builds for cfg, the same configuration forced onto 8-byte words and
// onto 4-byte words with a 4-bit count, and the reference model.
type differentialCase struct {
	name string
	cfg  Config
	// origin is the second around which the random sequence starts.
	origin int64
	// skew is MaxFutureSkew in seconds, mirrored by the model.
	skew int64
}

func differentialCases() []differentialCase {
	limitAt24 := newWideLayout(maxCountBits)
	return []differentialCase{
		{
			name:   "3h window",
			cfg:    Config{Precision: time.Second, WindowSize: 3 * time.Hour, EpochUnit: EpochInSeconds},
			origin: 1_700_000_000,
		},
		{
			name:   "window at the 13-bit offset limit",
			cfg:    Config{Precision: time.Second, WindowSize: 4_097 * time.Second, EpochUnit: EpochInMillis},
			origin: 1_700_000_000,
		},
		{
			name: "window at the 9-bit offset limit",
			cfg: Config{
				Precision:  time.Second,
				WindowSize: 257 * time.Second,
				EpochUnit:  EpochInMillis,
				CountBits:  24,
			},
			origin: 1_700_000_000,
		},
		{
			name: "top of the range",
			cfg: Config{
				Precision:  time.Second,
				WindowSize: 257 * time.Second,
				EpochUnit:  EpochInSeconds,
				CountBits:  24,
			},
			origin: limitAt24.maxTimestamp() - 40_000,
		},
		{
			name: "bottom of the range",
			cfg: Config{
				Precision:  time.Second,
				WindowSize: 257 * time.Second,
				EpochUnit:  EpochInSeconds,
				CountBits:  24,
			},
			origin: limitAt24.minTimestamp(),
		},
		{
			name: "coarse precision, negative epochs",
			cfg: Config{
				Precision:  7 * time.Second,
				WindowSize: 700 * time.Second,
				EpochUnit:  EpochInNanos,
				CountBits:  16,
			},
			origin: -1_000_003,
		},
		{
			name: "narrowest count",
			cfg: Config{
				Precision:  time.Second,
				WindowSize: 524_289 * time.Second,
				EpochUnit:  EpochInSeconds,
				CountBits:  13,
			},
			origin: 1_700_000_000,
		},
		{
			name: "8-byte CountBits",
			cfg: Config{
				Precision:  time.Second,
				WindowSize: 300 * time.Second,
				EpochUnit:  EpochInSeconds,
				CountBits:  8,
			},
			origin: 1_700_000_000,
		},
		{
			name: "future skew",
			cfg: Config{
				Precision:     time.Second,
				WindowSize:    300 * time.Second,
				EpochUnit:     EpochInMillis,
				MaxFutureSkew: time.Minute,
			},
			origin: 1_700_000_000,
			skew:   60,
		},
	}
}

// TestWordWidthsAgreeOnEveryCall replays one random sequence per configuration
// on the cache New builds, on the same configuration forced onto 8-byte words,
// onto the 4-byte words New would pick without the compact ones, onto 4-byte
// words whose 4-bit count spills after 15 events and onto every compact layout
// of compactTestLayouts, on the fingerprinting caches New builds and with the
// 4-bit count, and on the reference model. The sequence mixes in-order events,
// bursts on one bucket, out-of-order and late events, reads before and after
// the mark, idle keys, jumps of the mark by a few windows, by more than a
// 4-byte word reaches and by years, and sweeps. Every Store and Get must return
// the same on all of them, and every 64 steps the caches must agree on Stats
// and on the events each key retains.
func TestWordWidthsAgreeOnEveryCall(t *testing.T) {
	for _, tc := range differentialCases() {
		t.Run(tc.name, func(t *testing.T) {
			requireWordWidthsAgree(t, tc)
		})
	}
}

func requireWordWidthsAgree(t *testing.T, tc differentialCase) {
	t.Helper()
	const steps = 3_000

	clock := newFakeClock(0)
	cfg := tc.cfg
	if tc.skew > 0 {
		cfg.Clock = clock.read
	}
	unit := nanosPerUnit(cfg.EpochUnit)
	perSecond := int64(time.Second) / unit
	fingerprinted := cfg
	fingerprinted.FingerprintKeys = true
	caches := []*Cache{
		newTestCache(t, cfg),
		newTestCacheWithLayout(t, cfg, newWideLayout(cfg.countBits())),
		newTestCacheWithLayout(t, cfg, cfg.bucketLayout()),
		newTestCacheWithLayout(t, cfg, newNarrowLayout(cfg.countBits(), fuzzNarrowCountBits)),
		newTestCache(t, fingerprinted),
		newTestCacheWithLayout(t, fingerprinted, newNarrowLayout(cfg.countBits(), fuzzNarrowCountBits)),
	}
	for _, layout := range compactTestLayouts(cfg) {
		caches = append(caches, newTestCacheWithLayout(t, cfg, layout))
	}
	seq := newDifferentialSequence(tc, caches[0].layout)
	model := newWindowModel(int64(cfg.Precision/time.Second), int64(cfg.WindowSize/time.Second), caches[0].layout)
	future := futureModel{model: model, skew: tc.skew}

	for step := range steps {
		op := seq.next()
		clock.set(seq.now * perSecond)
		epoch := op.second*perSecond + op.jitter%perSecond
		switch op.kind {
		case opStore:
			want := future.store(op.second, op.key, seq.now)
			for i, c := range caches {
				if got := c.Store(epoch, op.key); got != want {
					t.Fatalf(
						"step %d, cache %d (%+v): Store(%d s, %s) = %d, want %d",
						step,
						i,
						c.layout,
						op.second,
						op.key,
						got,
						want,
					)
				}
			}
		case opGet:
			want := future.get(op.second, op.key, seq.now)
			for i, c := range caches {
				if got := c.Get(epoch, op.key); got != want {
					t.Fatalf(
						"step %d, cache %d (%+v): Get(%d s, %s) = %d, want %d",
						step,
						i,
						c.layout,
						op.second,
						op.key,
						got,
						want,
					)
				}
			}
		case opSweep:
			for _, c := range caches {
				c.sweep()
			}
		}
		if step%64 == 0 {
			requireCachesAgreeOnRetention(t, step, caches)
		}
	}
	requireCachesAgreeOnRetention(t, steps, caches)
	stats := caches[0].Stats()
	requireEveryOutcome(t, stats)
	if tc.skew > 0 && (stats.Future == 0 || stats.GetFuture == 0) {
		t.Fatalf("Stats = %+v, want future events refused by Store and Get", stats)
	}
}

// requireEveryOutcome guards the differential test against agreeing on
// nothing: the sequence must have stored, rejected late events and read, live
// and late.
func requireEveryOutcome(t *testing.T, stats Stats) {
	t.Helper()
	if stats.Accepted < 500 || stats.Late < 50 || stats.GetHit < 200 || stats.GetLate < 20 {
		t.Fatalf("Stats = %+v, want at least 500 accepted, 50 late, 200 hits and 20 late reads", stats)
	}
}

func requireCachesAgreeOnRetention(t *testing.T, step int, caches []*Cache) {
	t.Helper()

	want := caches[0].Stats()
	for i, c := range caches[1:] {
		if got := c.Stats(); got != want {
			t.Fatalf("step %d: cache %d Stats = %+v, want %+v", step, i+1, got, want)
		}
	}
	for k := range differentialKeys {
		key := differentialKey(k)
		wantEvents, _, wantOK := caches[0].retainedOf(key)
		for i, c := range caches[1:] {
			if events, _, ok := c.retainedOf(key); events != wantEvents || ok != wantOK {
				t.Fatalf("step %d: cache %d retains %d events of %s (present %t), want %d (present %t)",
					step, i+1, events, key, ok, wantEvents, wantOK)
			}
		}
	}
}

// futureModel adds the MaxFutureSkew rule to windowModel: an epoch past the
// mark and more than skew past the clock is refused before anything else but
// the range check.
type futureModel struct {
	model *windowModel
	skew  int64
}

func (f futureModel) isFuture(second, now int64) bool {
	timestamp := f.model.bucket(second)
	if f.skew == 0 || !f.model.representable(timestamp) {
		return false
	}
	return (!f.model.observed || timestamp > f.model.highWater) && timestamp > f.model.bucket(now)+f.skew
}

func (f futureModel) store(second int64, key string, now int64) int {
	if f.isFuture(second, now) {
		return FutureEvent
	}
	return f.model.store(second, key)
}

func (f futureModel) get(second int64, key string, now int64) int {
	if f.isFuture(second, now) {
		return FutureEvent
	}
	return f.model.get(second, key)
}

const differentialKeys = 6

func differentialKey(k int) string { return fmt.Sprintf("key-%d", k) }

type opKind int

const (
	opStore opKind = iota
	opGet
	opSweep
)

type differentialOp struct {
	kind   opKind
	key    string
	second int64
	jitter int64
}

// differentialSequence generates the operations of TestWordWidthsAgreeOnEveryCall.
// now is the second the sequence has reached, which also drives the clock.
type differentialSequence struct {
	rng       *rand.Rand
	now       int64
	precision int64
	window    int64
	// reach is the furthest a timestamp lies after its base in the cache New
	// built, so the jumps can step past it.
	reach int64
	// maxSecond bounds the jumps, so that every epoch the sequence produces
	// stays within an int64 in the configuration's unit, and the sequence keeps
	// to the accepted range instead of ending in nothing but rejections.
	maxSecond int64
	burst     int
	key       string
}

func newDifferentialSequence(tc differentialCase, layout bucketLayout) *differentialSequence {
	return &differentialSequence{
		rng:       rand.New(rand.NewPCG(uint64(tc.origin), uint64(len(tc.name)))),
		now:       tc.origin,
		precision: int64(tc.cfg.Precision / time.Second),
		window:    int64(tc.cfg.WindowSize / time.Second),
		reach:     layout.maxOffset,
		maxSecond: min(
			math.MaxInt64/(int64(time.Second)/nanosPerUnit(tc.cfg.EpochUnit))/2,
			layout.maxTimestamp()-1_000,
		),
	}
}

func (s *differentialSequence) next() differentialOp {
	if s.burst > 0 {
		s.burst--
		return differentialOp{kind: opStore, key: s.key, second: s.now}
	}
	key := differentialKey(s.rng.IntN(differentialKeys))
	jitter := s.rng.Int64N(math.MaxInt32)
	switch roll := s.rng.IntN(1000); {
	case roll < 400:
		s.now += s.rng.Int64N(2) * s.precision
		return differentialOp{kind: opStore, key: key, second: s.now, jitter: jitter}
	case roll < 430:
		s.burst, s.key = 10+s.rng.IntN(30), key
		return differentialOp{kind: opStore, key: key, second: s.now}
	case roll < 650:
		return differentialOp{
			kind:   opStore,
			key:    key,
			second: s.now - s.behind(),
			jitter: jitter,
		}
	case roll < 900:
		return differentialOp{
			kind:   opGet,
			key:    key,
			second: s.now - s.behind(),
			jitter: jitter,
		}
	case roll < 920:
		return differentialOp{kind: opGet, key: key, second: s.now + s.rng.Int64N(120), jitter: jitter}
	case roll < 930:
		return differentialOp{kind: opStore, key: key, second: s.now + 30 + s.rng.Int64N(120), jitter: jitter}
	case roll < 960:
		return differentialOp{kind: opSweep}
	case roll < 985:
		s.jump(s.window * (1 + s.rng.Int64N(3)))
	case roll < 997:
		s.jump(s.reach + 1 + s.rng.Int64N(s.reach+1))
	default:
		s.jump(1 << 34)
	}
	return differentialOp{kind: opStore, key: key, second: s.now, jitter: jitter}
}

// behind returns how far before the mark an out-of-order event or a read
// lands: anywhere in the window, and a fifth of the time before it.
func (s *differentialSequence) behind() int64 {
	return s.rng.Int64N(s.window + s.window/4 + 3*s.precision)
}

// jump moves the sequence forward by seconds, unless that would take it past
// maxSecond.
func (s *differentialSequence) jump(seconds int64) {
	if s.now < s.maxSecond-seconds {
		s.now += seconds
	}
}

// narrowLimitConfig is a 4-byte configuration whose window sits exactly at the
// limit of its layout: CountBits 24 keeps the base to 256-second steps, and the
// 9 offset bits left wrap every 512 seconds.
func narrowLimitConfig() Config {
	return Config{Precision: time.Second, WindowSize: 257 * time.Second, EpochUnit: EpochInSeconds, CountBits: 24}
}

// TestWindowAtTheLimitReachesTheLastOffset walks the cutoff one second at a time
// across a whole granule of the base, at a window exactly at the limit of its
// 4-byte layout, storing each time at the mark and at the oldest live second:
// the offsets of the two from the base then cover everything up to maxOffset,
// which a word of the newest bucket reaches when the cutoff sits just below a
// granule boundary. The cache must agree with the same configuration on
// 8-byte words, on the compact words New picks for it and with the model at
// every step.
func TestWindowAtTheLimitReachesTheLastOffset(t *testing.T) {
	cfg := narrowLimitConfig()
	narrow := newTestCacheWithLayout(t, cfg, cfg.bucketLayout())
	if narrow.narrowShards == nil || narrow.layout.maxWindow() != int64(cfg.WindowSize/time.Second) {
		t.Fatalf("layout = %+v, want 4-byte words whose maxWindow is the window", narrow.layout)
	}
	caches := []*Cache{narrow, newTestCacheWithLayout(t, cfg, newWideLayout(cfg.countBits())), newTestCache(t, cfg)}
	model := newWindowModel(1, int64(cfg.WindowSize/time.Second), narrow.layout)

	l := narrow.layout
	window := int64(cfg.WindowSize / time.Second)
	origin := int64(1_700_000_000) &^ (1<<l.baseShift - 1)
	reached := int64(0)
	for cutoff := origin; cutoff < origin+2<<l.baseShift; cutoff++ {
		for _, second := range []int64{cutoff + window, cutoff + 1, cutoff + window, cutoff + 1} {
			want := model.store(second, "k")
			for i, c := range caches {
				if got := c.Store(second, "k"); got != want {
					t.Fatalf("cutoff %d: cache %d Store(%d) = %d, want %d", cutoff, i, second, got, want)
				}
			}
		}
		reached = max(reached, cutoff+window-l.base(l.baseFor(cutoff)))
	}
	if reached != l.maxOffset {
		t.Fatalf("furthest offset stored = %d, want maxOffset %d", reached, l.maxOffset)
	}
}

// TestIdleKeyFarBehindTheCutoff covers a key left alone while the mark moved
// further than a 4-byte word reaches from its base: its words still decode from
// the base it was last stored under, so Get counts none of them, a Store
// replaces them with its own event, and a sweep removes the keys nobody touched.
// TestCompactIdleKeyFarBehindTheCutoff covers the compact words New picks for
// the same window.
func TestIdleKeyFarBehindTheCutoff(t *testing.T) {
	for _, gap := range []int64{3*512 + 5, 1 << 20, 1 << 36} {
		t.Run(fmt.Sprint(gap), func(t *testing.T) {
			cfg := narrowLimitConfig()
			c := newTestCacheWithLayout(t, cfg, cfg.bucketLayout())
			if c.narrowShards == nil || c.layout.maxOffset != 511 {
				t.Fatalf("layout = %+v, want 4-byte words with 9 offset bits", c.layout)
			}
			const origin = 1_700_000_000
			for second := range int64(200) {
				c.Store(origin+second, "idle")
				c.Store(origin+second, "swept")
			}

			now := origin + 200 + gap
			if got := c.Store(now, "mark"); got != 1 {
				t.Fatalf("Store moving the mark = %d, want 1", got)
			}
			if got := c.Get(now, "idle"); got != 0 {
				t.Fatalf("Get of the idle key = %d, want 0", got)
			}
			if got := c.Store(now-1, "idle"); got != 1 {
				t.Fatalf("Store on the idle key = %d, want 1", got)
			}
			if got, want := c.bucketBreadth("idle"), 1; got != want {
				t.Fatalf("idle key retains %d words after the Store, want %d", got, want)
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

// TestStaleCutoffReadsTheEntryFromItsOwnBase covers what Get and the janitor
// see when a Store rebased the entry under a newer cutoff between their read of
// the cutoff and the shard lock: a cutoff older than the base. The words still
// decode from the base, every one of them counts as alive, and the prune of a
// sweep under that cutoff leaves the entry, base included, untouched.
func TestStaleCutoffReadsTheEntryFromItsOwnBase(t *testing.T) {
	l := newNarrowLayout(24, 23)
	const newCutoff = 1_700_000_000
	e := &entry[uint32]{base: l.baseFor(newCutoff)}
	for second := range int64(100) {
		e.insert(l, newCutoff+1+second, testWindowBuckets)
	}
	before := *e

	for _, stale := range []int64{newCutoff - 1, newCutoff - 1_000, newCutoff - 1<<30, math.MinInt64} {
		if got := e.liveCount(l, stale); got != 100 {
			t.Fatalf("liveCount(%d) = %d, want 100", stale, got)
		}
		if got := e.firstAlive(l, stale); got != 0 {
			t.Fatalf("firstAlive(%d) = %d, want 0", stale, got)
		}
		e.prune(l, stale)
		if e.base != before.base || len(e.buckets) != len(before.buckets) || e.total != before.total {
			t.Fatalf("prune(%d) changed the entry: base %d -> %d, %d -> %d words",
				stale, before.base, e.base, len(before.buckets), len(e.buckets))
		}
	}
}

// TestNarrowWordSpillsAtItsCount drives the production configuration on the
// 4-byte words New picks for it without the compact ones, a 3-hour window of
// one-second buckets with 18 count bits, past the count of one 4-byte word:
// the bucket continues in a second word with the same timestamp, in order and
// out of order, and every event is counted. TestCompactCountTakesOneWordPerDigit
// covers the compact words.
func TestNarrowWordSpillsAtItsCount(t *testing.T) {
	cfg := Config{Precision: time.Second, WindowSize: 3 * time.Hour, EpochUnit: EpochInSeconds}
	c := newTestCacheWithLayout(t, cfg, cfg.bucketLayout())
	if c.narrowShards == nil || c.layout.maxCount != 1<<18-1 {
		t.Fatalf("layout = %+v, want 4-byte words with an 18-bit count", c.layout)
	}
	const second = 1_700_000_000
	events := c.layout.maxCount + 1
	for range events {
		c.Store(second, "hot")
	}
	if got := c.Store(second+1, "hot"); got != events+1 {
		t.Fatalf("Store after the spill = %d, want %d", got, events+1)
	}
	for range c.layout.maxCount {
		c.Store(second, "hot")
	}
	if got, want := c.Get(second+1, "hot"), events+1+c.layout.maxCount; got != want {
		t.Fatalf("Get = %d, want %d", got, want)
	}
	if got, want := c.bucketBreadth("hot"), 4; got != want {
		t.Fatalf("words = %d, want %d (two full, one spill, one for the next second)", got, want)
	}
	if got := c.Store(second+3*3600, "hot"); got != 2 {
		t.Fatalf("Store once the spilled second expired = %d, want 2", got)
	}
}

// TestTotalBeyondTheExactRange covers a key retaining unknownTotal events or
// more, which only full words can reach, so the entry is built directly in the
// shard: Get and Store sum its words instead of trusting the total, a Store
// whose prune leaves fewer events records the exact total again, and a sweep of
// the emptied key removes it.
func TestTotalBeyondTheExactRange(t *testing.T) {
	cases := []struct {
		name   string
		cfg    Config
		layout bucketLayout
	}{
		{"8-byte words", totalTestConfig(maxCountBits), newWideLayout(maxCountBits)},
		{"4-byte words", totalTestConfig(defaultCountBits), newNarrowLayout(defaultCountBits, 18)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestCacheWithLayout(t, tc.cfg, tc.layout)
			if tc.layout.fitsNarrowWords() {
				requireTotalBeyondTheExactRange[uint32](t, c)
				return
			}
			requireTotalBeyondTheExactRange[uint64](t, c)
		})
	}
}

func totalTestConfig(countBits int) Config {
	return Config{
		Precision:  time.Second,
		WindowSize: 300 * time.Second,
		EpochUnit:  EpochInSeconds,
		CountBits:  countBits,
	}
}

// putEntry installs e as the entry of key, in a cache whose words are W.
func putEntry[W word](t *testing.T, c *Cache, key string, e *entry[W]) {
	t.Helper()
	c.keyedShardOf(key).put(e)
}

// fullWords returns n full words of the bucket at timestamp.
func fullWords[W word](l bucketLayout, timestamp int64, n int) []W {
	words := make([]W, n)
	for i := range words {
		words[i] = W(l.floor(timestamp) | int64(l.maxCount))
	}
	return words
}

func requireTotalBeyondTheExactRange[W word](t *testing.T, c *Cache) {
	t.Helper()
	const origin = 1_700_000_000
	l := c.layout
	c.Store(origin+3, "mark")

	// One full word at origin and at origin+2 and +3, and enough at origin+1
	// that the key holds more than unknownTotal events even once origin
	// expires, and fewer once origin+2 does.
	spill := unknownTotal/l.maxCount + 1
	e := &entry[W]{base: l.baseFor(c.cutoff())}
	e.buckets = append(e.buckets, fullWords[W](l, origin, 1)...)
	e.buckets = append(e.buckets, fullWords[W](l, origin+1, spill)...)
	e.buckets = append(e.buckets, fullWords[W](l, origin+2, 1)...)
	e.buckets = append(e.buckets, fullWords[W](l, origin+3, 1)...)
	events := len(e.buckets) * l.maxCount
	e.total = totalOf(events)
	putEntry(t, c, "big", e)

	if got := c.Get(origin+3, "big"); got != events {
		t.Fatalf("Get = %d, want %d", got, events)
	}
	if got := c.Store(origin+3, "big"); got != events+1 {
		t.Fatalf("Store = %d, want %d", got, events+1)
	}
	if e.total != unknownTotal {
		t.Fatalf("total after a Store = %d, want unknownTotal", e.total)
	}

	c.Store(origin+300, "mark") // origin expires.
	events -= l.maxCount
	if got := c.Get(origin+300, "big"); got != events+1 {
		t.Fatalf("Get once origin expired = %d, want %d", got, events+1)
	}
	if got := c.Store(origin+300, "big"); got != events+2 {
		t.Fatalf("Store once origin expired = %d, want %d", got, events+2)
	}
	if e.total != unknownTotal {
		t.Fatalf("total of %d events = %d, want unknownTotal", events+2, e.total)
	}

	c.Store(origin+302, "mark") // origin+1 and origin+2 expire.
	want := l.maxCount + 2      // origin+3 and the two events at origin+300.
	if got := c.Get(origin+302, "big"); got != want {
		t.Fatalf("Get once origin+2 expired = %d, want %d", got, want)
	}
	if got := c.Store(origin+302, "big"); got != want+1 {
		t.Fatalf("Store once origin+2 expired = %d, want %d", got, want+1)
	}
	if int(e.total) != want+1 {
		t.Fatalf("total after the prune = %d, want the exact %d", e.total, want+1)
	}

	c.Store(origin+1_000, "mark")
	c.sweep()
	if got := c.retainedEvents("big"); got != -1 {
		t.Fatalf("emptied key retains %d events after a sweep, want it removed", got)
	}
}

// TestStoreRecountsAtUnknownTotal pins the step from an exact total to
// unknownTotal: the event that takes the total to unknownTotal is counted, the
// Store returns the sum of the words, and every later Store recounts, while
// the total stays at unknownTotal.
func TestStoreRecountsAtUnknownTotal(t *testing.T) {
	const second = 1_700_000_000
	l := newWideLayout(maxCountBits)
	c := newTestCacheWithLayout(t, totalTestConfig(maxCountBits), l)
	c.Store(second, "mark")

	full := (unknownTotal - 1) / l.maxCount
	e := &entry[uint64]{base: l.baseFor(c.cutoff())}
	e.buckets = append(
		fullWords[uint64](l, second, full),
		uint64(l.floor(second)|int64(unknownTotal-1-full*l.maxCount)),
	)
	e.total = unknownTotal - 1
	putEntry(t, c, "big", e)

	for i := range 3 {
		if got, want := c.Store(second, "big"), unknownTotal+i; got != want {
			t.Fatalf("Store %d = %d, want %d", i, got, want)
		}
		if e.total != unknownTotal {
			t.Fatalf("total after Store %d = %d, want unknownTotal", i, e.total)
		}
	}
	if got, want := c.Get(second, "big"), unknownTotal+2; got != want {
		t.Fatalf("Get = %d, want %d", got, want)
	}
}

// layoutCase is one bucket layout the white-box property tests run on.
type layoutCase struct {
	name   string
	layout bucketLayout
}

// propertyLayouts are the layouts the white-box property tests run on: both
// widths, with a count narrow enough that their random entries spill, and the
// layouts of the production window and of the 9-bit offset limit.
func propertyLayouts() []layoutCase {
	return []layoutCase{
		{"8-byte/countBits=8", newWideLayout(minCountBits)},
		{"8-byte/countBits=20", newWideLayout(defaultCountBits)},
		{"4-byte/countBits=20/count=8", newNarrowLayout(defaultCountBits, 8)},
		{"4-byte/countBits=20/count=18", newNarrowLayout(defaultCountBits, 18)},
		{"4-byte/countBits=24/count=23", newNarrowLayout(maxCountBits, 23)},
	}
}

// propertyOrigins returns the first timestamps of the random entries the
// property tests build under l, spanning span seconds: zero, negative, both ends
// of the range and, for 4-byte words, straddling the wrap of their low bits.
func propertyOrigins(l bucketLayout, span int64) []int64 {
	origins := []int64{0, -1_000_003, l.minTimestamp(), l.maxTimestamp() - 2*span}
	if l.fitsNarrowWords() {
		origins = append(origins, 5*(l.maxOffset+1)-span/2)
	}
	return origins
}
