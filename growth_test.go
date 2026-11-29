package slidingcache

import (
	"fmt"
	"runtime"
	"testing"
	"time"
)

// growthWindow is the window, in one-second buckets, that the growth tests run
// against: the 3 hours of the production workload, which New stores in compact
// words.
const growthWindow = 3 * 60 * 60

// growthBaseEpoch is the second the growth tests start their keys at.
const growthBaseEpoch = 1_700_000_000

// growthEncodings are the two encodings the growth tests run on, at the
// growthWindow: the compact words New picks and the 4-byte words it would
// pick without them.
func growthEncodings() []struct {
	name      string
	wordBytes int
	layout    bucketLayout
} {
	cfg := growthConfig()
	compact, _ := cfg.compactLayout()
	return []struct {
		name      string
		wordBytes int
		layout    bucketLayout
	}{
		{"compact", 2, compact},
		{"4-byte", 4, cfg.bucketLayout()},
	}
}

func growthConfig() Config {
	return Config{Precision: time.Second, WindowSize: growthWindow * time.Second, EpochUnit: EpochInSeconds}
}

func newGrowthTestCache(t *testing.T, layout bucketLayout) *Cache {
	t.Helper()
	return newTestCacheWithLayout(t, growthConfig(), layout)
}

// capacityOf returns the capacity of key's bucket array. It is the whole array
// until prune re-slices the array forward, which hides the dropped prefix from
// it.
func (c *Cache) capacityOf(key string) int {
	return c.keyedShardOf(key).capacity()
}

// usedWordsOf returns the words of key's array in use: its buckets, and for a
// compact entry its header and directory too.
func (c *Cache) usedWordsOf(key string) int {
	return c.keyedShardOf(key).used()
}

// storeSecondly stores one event for every key at every second in [from, to),
// keys interleaved as they would be behind one high-water mark, and checks that
// each Store returns every event the key has received within the window, the
// window being growthWindow seconds.
func storeSecondly(t *testing.T, c *Cache, keys []string, from, to int) {
	t.Helper()
	for second := from; second < to; second++ {
		for _, key := range keys {
			want := min(second+1, growthWindow)
			if got := c.Store(growthBaseEpoch+int64(second), key); got != want {
				t.Fatalf("Store(second %d, %q) = %d, want %d", second, key, got, want)
			}
		}
	}
}

// allocationsOf returns how many heap objects, and how many bytes, run
// allocates. testing.AllocsPerRun would round a handful of allocations over
// many Stores down to zero.
func allocationsOf(run func()) (objects, bytes uint64) {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	run()
	runtime.ReadMemStats(&after)
	return after.Mallocs - before.Mallocs, after.TotalAlloc - before.TotalAlloc
}

// requireRegrowthsWithin fails the test when objects allocations of bytes in
// total exceed maxRegrowths arrays of at most arrayBytes each. Under the race
// detector it only logs them: its instrumentation allocates too.
func requireRegrowthsWithin(t *testing.T, objects, bytes, maxRegrowths, arrayBytes uint64) {
	t.Helper()
	if raceEnabled {
		t.Logf("race detector: sliding allocated %d objects, %d bytes; not checked", objects, bytes)
		return
	}
	if objects > maxRegrowths {
		t.Fatalf("sliding a window allocated %d times, want at most %d", objects, maxRegrowths)
	}
	if limit := objects * arrayBytes; bytes > limit {
		t.Fatalf("sliding a window allocated %d bytes in %d objects, want at most %d", bytes, objects, limit)
	}
}

// heapInUse returns the bytes of live heap objects after a collection.
func heapInUse() uint64 {
	var stats runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&stats)
	return stats.HeapAlloc
}

// TestFilledKeyKeepsItsArrayCloseToItsLength fills keys with every bucket count
// up to 2,000 and checks that none holds an array of more than 8/5 of the words
// it uses: a quarter of growth, plus the rounding up to the allocator's size
// class. Growing by append left up to twice the words, from 129 buckets up to
// 256.
func TestFilledKeyKeepsItsArrayCloseToItsLength(t *testing.T) {
	const maxBuckets = 2_000
	for _, encoding := range growthEncodings() {
		t.Run(encoding.name, func(t *testing.T) {
			c := newGrowthTestCache(t, encoding.layout)
			for buckets := 1; buckets <= maxBuckets; buckets++ {
				key := fmt.Sprintf("buckets=%d", buckets)
				for second := range buckets {
					if got, want := c.Store(growthBaseEpoch+int64(second), key), second+1; got != want {
						t.Fatalf("Store(second %d, %q) = %d, want %d", second, key, got, want)
					}
				}
				used := c.usedWordsOf(key)
				if got, limit := c.capacityOf(key), used*8/5; got > max(limit, used) {
					t.Fatalf("%d buckets, %d words used, are held in %d words, want at most %d",
						buckets, used, got, limit)
				}
			}
		})
	}
}

// TestDenseKeySlidesWithinAnEighthOfItsWindow fills a key with one event per
// second for a whole window and slides it for another. Its array never grows
// past the window plus an eighth, rounded up by the allocator, and sliding
// reallocates it at most once per window/8 new buckets, each time into an
// array of that same bound: the eighth is the room it slides into.
func TestDenseKeySlidesWithinAnEighthOfItsWindow(t *testing.T) {
	const (
		maxWords     = growthWindow * 5 / 4
		maxRegrowths = 8
	)
	for _, encoding := range growthEncodings() {
		t.Run(encoding.name, func(t *testing.T) {
			c := newGrowthTestCache(t, encoding.layout)
			keys := []string{"dense"}

			storeSecondly(t, c, keys, 0, growthWindow)
			if got := c.capacityOf("dense"); got > maxWords {
				t.Fatalf("a full window of %d buckets is held in %d words, want at most %d",
					growthWindow, got, maxWords)
			}

			objects, bytes := allocationsOf(func() { storeSecondly(t, c, keys, growthWindow, 2*growthWindow) })
			requireRegrowthsWithin(t, objects, bytes, maxRegrowths, uint64(maxWords*encoding.wordBytes))
		})
	}
}

// TestSpillingKeySlidesWithinAnEighthOfItsWords is
// TestDenseKeySlidesWithinAnEighthOfItsWindow for a key whose every bucket
// spills into four words, so that it retains four times as many words as its
// window has buckets: the bound then follows what it retains.
func TestSpillingKeySlidesWithinAnEighthOfItsWords(t *testing.T) {
	const (
		window         = 300
		countBits      = 8
		wordsPerSecond = 4
		perSecond      = wordsPerSecond * (1<<countBits - 1)
		retainedWords  = window * wordsPerSecond
		maxWords       = retainedWords * 5 / 4
		maxRegrowths   = 8
		wordBytes      = 8
	)
	c := newTestCache(t, Config{
		Precision:  time.Second,
		WindowSize: window * time.Second,
		EpochUnit:  EpochInSeconds,
		CountBits:  countBits,
	})
	store := func(from, to int) {
		for second := from; second < to; second++ {
			for event := range perSecond {
				want := min(second, window-1)*perSecond + event + 1
				if got := c.Store(growthBaseEpoch+int64(second), "spilling"); got != want {
					t.Fatalf("Store(second %d) = %d, want %d", second, got, want)
				}
			}
		}
	}

	store(0, window)
	if _, words, _ := c.retainedOf("spilling"); words != retainedWords {
		t.Fatalf("a full window retains %d words, want %d", words, retainedWords)
	}
	if got := c.capacityOf("spilling"); got > maxWords {
		t.Fatalf("%d words are held in an array of %d, want at most %d", retainedWords, got, maxWords)
	}

	objects, bytes := allocationsOf(func() { store(window, 2*window) })
	requireRegrowthsWithin(t, objects, bytes, maxRegrowths, maxWords*wordBytes)
}

// TestKeysThatGoQuietReleaseTheirArrays fills keys with a full window of one
// event per second, thins them out for two more windows, and checks that the
// cache gives back at least three quarters of the memory their dense windows
// took.
//
// Prune re-slices a long survivor run forward, which hides the dropped prefix
// from cap, and right-sizes against cap: a thinning key whose capacity stays
// below twice its buckets, because the room left at the end of its array is
// smaller than what it retains, keeps the whole array until it fills that room
// and regrows from what it retains. A key that retains more than its room
// fills it within a window, so two windows are enough for the rates below. The
// late case thins keys whose room is all but gone.
func TestKeysThatGoQuietReleaseTheirArrays(t *testing.T) {
	for _, encoding := range growthEncodings() {
		t.Run(encoding.name, func(t *testing.T) {
			requireQuietKeysRelease(t, encoding.layout, encoding.wordBytes)
		})
	}
}

func requireQuietKeysRelease(t *testing.T, layout bucketLayout, wordBytes int) {
	t.Helper()
	const keyCount = 64
	denseHeap := keyCount * growthWindow * wordBytes
	tests := []struct {
		name string
		// roomLeft is how many free words the arrays have when the keys thin out,
		// or -1 to thin them out as soon as their window is full.
		roomLeft int
		period   int
	}{
		{name: "thinning to one event every 10 s", roomLeft: -1, period: 10},
		{name: "thinning to one event every 14 s", roomLeft: -1, period: 14},
		{name: "thinning late in the array to one event every 400 s", roomLeft: 40, period: 400},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newGrowthTestCache(t, layout)
			keys := make([]string, keyCount)
			for i := range keys {
				keys[i] = fmt.Sprintf("quiet-%d", i)
			}

			storeSecondly(t, c, keys, 0, growthWindow)
			second := growthWindow
			for tt.roomLeft >= 0 && c.capacityOf(keys[0])-c.usedWordsOf(keys[0]) > tt.roomLeft {
				storeSecondly(t, c, keys, second, second+1)
				second++
			}
			dense := heapInUse()

			for end := second + 2*growthWindow; second < end; second += tt.period {
				for _, key := range keys {
					if got := c.Store(growthBaseEpoch+int64(second), key); got < 1 {
						t.Fatalf("Store(second %d, %q) = %d, want a live count", second, key, got)
					}
				}
			}
			quiet := heapInUse()

			if released, want := int64(dense)-int64(quiet), int64(denseHeap)*3/4; released < want {
				t.Fatalf("thinned keys released %d bytes, want at least %d", released, want)
			}
		})
	}
}
