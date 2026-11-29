package slidingcache

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"
)

// TestConfigCountBitsValidation pins the accepted values of Config.CountBits and
// the layout each of them selects for a one-minute window, including the zero
// value that stands for the default width: compact words in blocks of 4
// seconds, except at the narrowest CountBits, whose base is too coarse for them
// and for 4-byte words.
func TestConfigCountBitsValidation(t *testing.T) {
	t.Run("accepted", func(t *testing.T) {
		cases := []struct {
			countBits int
			want      bucketLayout
		}{
			{0, newCompactLayout(defaultCountBits, 2)},
			{minCountBits, newWideLayout(minCountBits)},
			{defaultCountBits, newCompactLayout(defaultCountBits, 2)},
			{maxCountBits, newCompactLayout(maxCountBits, 2)},
		}
		for _, tc := range cases {
			t.Run(fmt.Sprint(tc.countBits), func(t *testing.T) {
				c, err := New(Config{Precision: time.Second, WindowSize: time.Minute, CountBits: tc.countBits})
				if err != nil {
					t.Fatalf("New with CountBits %d returned error: %v", tc.countBits, err)
				}
				defer func() { _ = c.Close() }()

				if c.layout != tc.want {
					t.Fatalf("layout = %+v, want %+v", c.layout, tc.want)
				}
				for _, s := range c.compactShards {
					if s.layout != tc.want || !tc.want.fitsCompactWords() {
						t.Fatalf("2-byte shard layout = %+v, want %+v", s.layout, tc.want)
					}
				}
				if c.narrowShards != nil {
					t.Fatalf("4-byte shards set, want the layout %+v", tc.want)
				}
				for _, s := range c.wide.list() {
					if s.layout != tc.want || tc.want.fitsNarrowWords() {
						t.Fatalf("8-byte shard layout = %+v, want %+v", s.layout, tc.want)
					}
				}
			})
		}
	})

	t.Run("rejected", func(t *testing.T) {
		for _, countBits := range []int{-1, 1, minCountBits - 1, maxCountBits + 1, 32, 64} {
			t.Run(fmt.Sprint(countBits), func(t *testing.T) {
				c, err := New(Config{Precision: time.Second, WindowSize: time.Minute, CountBits: countBits})
				if err == nil {
					_ = c.Close()
					t.Fatalf("New with CountBits %d succeeded, want an error", countBits)
				}
				if !strings.Contains(err.Error(), "CountBits") {
					t.Fatalf("error %q does not mention CountBits", err)
				}
			})
		}
	})
}

// TestBucketLayoutBounds checks, for every documented CountBits at both word
// widths, the bounds a layout derives, and that the words of an entry decode
// back to the timestamps and counts they were packed from at both ends of their
// reach from bases across the range and on both sides of the wrap of a 4-byte
// word, that they order by timestamp relative to the base, and that the XOR
// checks tell their own bucket from every other in reach.
func TestBucketLayoutBounds(t *testing.T) {
	for _, bits := range []int{8, 12, 16, 20, 24} {
		layouts := map[string]bucketLayout{
			"8-byte":        newWideLayout(bits),
			"4-byte/count4": newNarrowLayout(bits, 4),
		}
		if l, ok := narrowLayoutFor(bits); ok {
			layouts["4-byte/widest"] = l
		}
		for name, l := range layouts {
			t.Run(fmt.Sprintf("%d/%s", bits, name), func(t *testing.T) {
				requireLayoutBounds(t, l, bits)
				for _, cutoff := range layoutBoundCutoffs(l) {
					if l.fitsNarrowWords() {
						requireWordsDecodeFromBase[uint32](t, l, cutoff)
					} else {
						requireWordsDecodeFromBase[uint64](t, l, cutoff)
					}
				}
				requireRangeBoundaries(t, l)
			})
		}
	}
}

// narrowLayoutFor returns the widest-count 4-byte layout of countBits, the one
// New picks for the shortest windows, when there is one.
func narrowLayoutFor(countBits int) (bucketLayout, bool) {
	l := Config{Precision: time.Second, WindowSize: time.Second, CountBits: countBits}.bucketLayout()
	return l, l.fitsNarrowWords()
}

func requireLayoutBounds(t *testing.T, l bucketLayout, countBits int) {
	t.Helper()

	if got, want := l.maxCount, 1<<l.countBits-1; got != want {
		t.Fatalf("maxCount = %d, want %d", got, want)
	}
	if got, want := l.minTimestamp(), int64(-1)<<(63-countBits); got != want {
		t.Fatalf("minTimestamp = %d, want %d", got, want)
	}
	if got, want := l.maxTimestamp(), int64(1)<<(63-countBits)-1; got != want {
		t.Fatalf("maxTimestamp = %d, want %d", got, want)
	}
	if got, want := l.baseShift, uint(32-countBits); got != want {
		t.Fatalf("baseShift = %d, want %d", got, want)
	}
	for _, cutoff := range []int64{math.MinInt64, l.minTimestamp() - 1, l.minTimestamp(), -1, 0, l.maxTimestamp() - 1} {
		stored := l.baseFor(cutoff)
		base := l.base(stored)
		if from := max(cutoff+1, l.minTimestamp()); base > from || from-base >= 1<<l.baseShift {
			t.Fatalf("baseFor(%d) = %d, want within %d s at or below %d", cutoff, base, 1<<l.baseShift, from)
		}
	}
}

// layoutBoundCutoffs returns cutoffs whose bases sit at both ends of the range,
// around zero, and with the furthest offset of their reach on either side of
// the wrap of a 4-byte word.
func layoutBoundCutoffs(l bucketLayout) []int64 {
	cutoffs := []int64{
		math.MinInt64, l.minTimestamp(), -1_000_003, -1, 0, 1_700_000_000, l.maxTimestamp() - l.maxOffset,
	}
	if l.fitsNarrowWords() {
		wrap := 3 * (l.maxOffset + 1)
		cutoffs = append(cutoffs, wrap-1, wrap-l.maxOffset/2, wrap-l.maxOffset-1)
	}
	return cutoffs
}

// requireWordsDecodeFromBase packs words at the timestamps an entry based under
// cutoff can hold, from its base to the furthest offset it reaches, and checks
// them against each other.
func requireWordsDecodeFromBase[W word](t *testing.T, l bucketLayout, cutoff int64) {
	t.Helper()

	e := &entry[W]{base: l.baseFor(cutoff)}
	base := l.base(e.base)
	timestamps := []int64{base, base + 1, base + l.maxOffset/2, base + l.maxOffset - 1, base + l.maxOffset}
	for i, timestamp := range timestamps {
		for _, count := range []int{1, l.maxCount} {
			w := W(l.floor(timestamp) | int64(count))
			requireWordDecodes(t, l, e, w, timestamp, count)
			for j, other := range timestamps {
				if same := l.sameBucket(int64(w), int64(W(l.floor(other)))); same != (i == j) {
					t.Fatalf("base %d: sameBucket(word of %d, floor of %d) = %t", base, timestamp, other, same)
				}
				accepts, want := l.accepts(int64(w), int64(W(l.floor(other)))), i == j && count < l.maxCount
				if accepts != want {
					t.Fatalf("base %d: word of %d with %d events accepts an event at %d: %t, want %t",
						base, timestamp, count, other, accepts, want)
				}
			}
		}
		if i > 0 {
			older := W(l.floor(timestamps[i-1])|int64(l.maxCount)) - W(l.floor(base))
			newer := W(l.floor(timestamp)|1) - W(l.floor(base))
			if older >= newer {
				t.Fatalf(
					"base %d: a full word of %d does not order below the first of %d",
					base,
					timestamps[i-1],
					timestamp,
				)
			}
		}
	}
}

func requireWordDecodes[W word](t *testing.T, l bucketLayout, e *entry[W], w W, timestamp int64, count int) {
	t.Helper()

	if got := e.timestamp(l, w); got != timestamp {
		t.Fatalf("base %d: word of %d decodes to timestamp %d", l.base(e.base), timestamp, got)
	}
	if got := l.count(int64(w)); got != count {
		t.Fatalf("word of %d events decodes to count %d", count, got)
	}
	if got, want := l.full(int64(w)), count == l.maxCount; got != want {
		t.Fatalf("word of %d events: full = %t, want %t", count, got, want)
	}
	if count < l.maxCount {
		incremented := w + 1
		if e.timestamp(l, incremented) != timestamp || l.count(int64(incremented)) != count+1 {
			t.Fatalf(
				"base %d: incrementing the word of %d moved its timestamp or miscounted",
				l.base(e.base),
				timestamp,
			)
		}
	}
}

func requireRangeBoundaries(t *testing.T, l bucketLayout) {
	t.Helper()

	cases := []struct {
		timestamp int64
		want      bool
	}{
		{l.minTimestamp() - 1, false},
		{l.minTimestamp(), true},
		{l.maxTimestamp(), true},
		{l.maxTimestamp() + 1, false},
	}
	for _, tc := range cases {
		if got := l.inRange(tc.timestamp); got != tc.want {
			t.Fatalf("inRange(%d) = %t, want %t", tc.timestamp, got, tc.want)
		}
	}
}

// TestCountBitsSpillAcrossLayouts drives a Cache of each width past the count a
// single word holds. The events are all counted whatever the width; only the
// number of words the key occupies changes, and a narrow count buys nothing but
// spills.
func TestCountBitsSpillAcrossLayouts(t *testing.T) {
	const (
		epoch  = 100
		events = 1000
	)

	for _, bits := range []int{8, 12, 24} {
		t.Run(fmt.Sprint(bits), func(t *testing.T) {
			c := newTestCache(t, Config{
				Precision:  time.Second,
				WindowSize: 10 * time.Second,
				EpochUnit:  EpochInSeconds,
				CountBits:  bits,
			})

			for i := range events {
				if got, want := c.Store(epoch, "k"), i+1; got != want {
					t.Fatalf("Store %d = %d, want %d", i, got, want)
				}
			}
			if got := c.Get(epoch, "k"); got != events {
				t.Fatalf("Get = %d, want %d", got, events)
			}
			wantWords := (events + c.layout.maxCount - 1) / c.layout.maxCount
			if got := c.bucketBreadth("k"); got != wantWords {
				t.Fatalf("words retained = %d, want %d", got, wantWords)
			}

			expired := int64(epoch + 11)
			if got := c.Store(expired, "k"); got != 1 {
				t.Fatalf("Store past the window = %d, want 1", got)
			}
			if got := c.bucketBreadth("k"); got != 1 {
				t.Fatalf("words retained after the spilled bucket expired = %d, want 1", got)
			}

			if got := c.Store(c.layout.maxTimestamp()+1, "k"); got != LateEvent {
				t.Fatalf("Store above the representable range = %d, want %d", got, LateEvent)
			}
			if got := c.Store(expired, "k"); got != 2 {
				t.Fatalf("Store after the rejected epoch = %d, want 2 (the high-water mark must not have moved)", got)
			}
		})
	}
}

// TestStoreGetMatchModelAcrossCountBits replays one fixed operation sequence
// against the reference model at the narrowest, default and widest widths, with
// bases chosen so that some epochs fall past the end of the layout's range and
// both implementations must reject them. It is the deterministic counterpart of
// FuzzStoreGetInvariants, which fuzzes the width as well.
func TestStoreGetMatchModelAcrossCountBits(t *testing.T) {
	ops := make([]byte, 256)
	for i := range ops {
		ops[i] = byte(37*i + 11)
	}

	for _, bits := range []int{minCountBits, defaultCountBits, maxCountBits} {
		t.Run(fmt.Sprint(bits), func(t *testing.T) {
			layout := newWideLayout(bits)
			for _, base := range []int64{1_700_000_000, layout.maxTimestamp(), layout.minTimestamp() + 1} {
				t.Run(fmt.Sprint(base), func(t *testing.T) {
					requireModelAgreement(t, bits, base, ops)
				})
			}
		})
	}
}
