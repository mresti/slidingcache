package slidingcache

import (
	"fmt"
	"math/rand"
	"runtime"
	"testing"
	"time"
)

// benchConfig is the default benchmark cache configuration: 1s precision, a
// one-hour window, second epochs, and a janitor interval long enough to keep
// background sweeps out of the measured hot loops.
func benchConfig() Config {
	return Config{
		Precision:     time.Second,
		WindowSize:    3600 * time.Second,
		EpochUnit:     EpochInSeconds,
		SweepInterval: time.Hour, // keep the janitor out of the measurement.
	}
}

func benchCache(b *testing.B) *Cache {
	b.Helper()
	return newBenchCache(b, benchConfig())
}

// benchCacheShards builds a benchmark cache with an explicit shard count, used
// by the shard-sensitivity benchmarks.
func benchCacheShards(b *testing.B, shards int) *Cache {
	b.Helper()
	cfg := benchConfig()
	cfg.Shards = shards
	return newBenchCache(b, cfg)
}

func newBenchCache(b *testing.B, cfg Config) *Cache {
	b.Helper()
	c, err := New(cfg)
	if err != nil {
		b.Fatalf("New returned error: %v", err)
	}
	b.Cleanup(func() { _ = c.Close() })
	return c
}

// BenchmarkStoreSingleKey characterizes the hot-key cost when every op opens a
// new bucket: with epoch advancing by one second per op, the key holds ~3600
// live buckets, each op appends one and each prune drops the expired one by
// re-slicing the long survivor run forward.
func BenchmarkStoreSingleKey(b *testing.B) {
	c := benchCache(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Store(int64(i), "single")
	}
}

func BenchmarkStoreManyKeys(b *testing.B) {
	c := benchCache(b)
	const keys = 100_000
	keySet := makeKeys(keys)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Store(int64(i), keySet[i%keys])
	}
}

// BenchmarkGetHit is the 1-key CPU-cache best case: the single entry stays hot
// in L1/L2, so it lower-bounds Get and is not representative of a populated map.
func BenchmarkGetHit(b *testing.B) {
	c := benchCache(b)
	c.Store(1000, "present")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Get(1000, "present")
	}
}

// BenchmarkGetMiss is the 1-key CPU-cache best case for a miss: a near-empty map
// with one absent lookup, so it lower-bounds the miss path rather than modeling
// a realistic map with cache misses.
func BenchmarkGetMiss(b *testing.B) {
	c := benchCache(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Get(1000, "absent")
	}
}

// BenchmarkStoreSteadyState measures the storage path in its steady-state
// regime: the epoch advances every op, so old events expire as the high-water
// mark moves and per-key entries stay bounded by the window. Per-op cost is
// therefore independent of b.N, unlike a fixed-epoch loop that grows entries
// without bound.
func BenchmarkStoreSteadyState(b *testing.B) {
	for _, keys := range []int{1_000, 10_000, 100_000} {
		b.Run(fmt.Sprintf("keys=%d", keys), func(b *testing.B) {
			c := benchCache(b)
			keySet := makeKeys(keys)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				c.Store(int64(i), keySet[i%keys])
			}
		})
	}
}

// BenchmarkStoreLateReject measures the rejection fast path explicitly: after a
// single Store advances the high-water mark far ahead, every subsequent Store at
// epoch 0 is expired and returns before any shard is touched.
func BenchmarkStoreLateReject(b *testing.B) {
	c := benchCache(b)
	c.Store(1_000_000, "high-water") // advance HW so epoch-0 stores are always late.
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Store(0, "late")
	}
}

// BenchmarkGetHitManyKeys measures Get against a fully populated 100k-key map,
// so lookups hit realistic hash and CPU-cache misses rather than a single hot
// entry. Each key holds one live event and reads never expire it, keeping the
// benchmark steady-state.
func BenchmarkGetHitManyKeys(b *testing.B) {
	const (
		keys      = 100_000
		liveEpoch = 1_000_000
	)
	c := benchCache(b)
	keySet := makeKeys(keys)
	populate(c, keySet)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Get(liveEpoch, keySet[i%keys])
	}
}

// BenchmarkParallelGet measures concurrent read throughput over a populated
// 100k-key map, with goroutines round-robining over the key set to spread load
// across shards. Reads never expire the single live event per key.
func BenchmarkParallelGet(b *testing.B) {
	const (
		keys      = 100_000
		liveEpoch = 1_000_000
	)
	c := benchCache(b)
	keySet := makeKeys(keys)
	populate(c, keySet)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			c.Get(liveEpoch, keySet[i%keys])
			i++
		}
	})
}

// BenchmarkParallelMixed measures a concurrent 90% Get / 10% Store workload over
// a populated 100k-key map. The epoch advances per goroutine, so a key is
// re-stored only after ~keys ops (far beyond the window) and its prior event has
// already expired: entries stay bounded and per-op cost is b.N-independent. As
// the initial events age past the window, untouched keys drift from hits to
// misses; both are realistic map lookups.
func BenchmarkParallelMixed(b *testing.B) {
	const (
		keys      = 100_000
		baseEpoch = 1_000_000
	)
	c := benchCache(b)
	keySet := makeKeys(keys)
	populate(c, keySet)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := keySet[i%keys]
			if i%10 == 0 {
				c.Store(int64(baseEpoch+i), key)
			} else {
				c.Get(int64(baseEpoch+i), key)
			}
			i++
		}
	})
}

// BenchmarkStoreOutOfOrder measures the worst-case ordered-insert cost on a
// single hot key: the epoch is jittered back by up to 1800s, so events arrive
// out of order and land mid-slice, forcing a memmove on every insert that opens
// a bucket; repeats of an already-populated bucket only increment it. HW tracks
// i while jitter < window, so events are never late and the entry stays bounded
// at ~window live buckets.
func BenchmarkStoreOutOfOrder(b *testing.B) {
	jitter := makeJitter(1024)
	c := benchCache(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		epoch := int64(i) - jitter[i%len(jitter)]
		c.Store(epoch, "hot")
	}
}

// BenchmarkSweep measures the per-sweep traversal cost of a shard map populated
// with live events, calling sweep directly. The cutoff expires nothing, so this
// is steady-state whole-map traversal. ns/op approximates the per-shard
// lock-hold latency spike concurrent Stores observe during a sweep, divided by
// the shard count.
func BenchmarkSweep(b *testing.B) {
	for _, keys := range []int{10_000, 100_000} {
		b.Run(fmt.Sprintf("keys=%d", keys), func(b *testing.B) {
			c := benchCache(b)
			populate(c, makeKeys(keys))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				c.sweep()
			}
		})
	}
}

func BenchmarkParallelStore(b *testing.B) {
	c := benchCache(b)
	const keys = 10_000
	keySet := makeKeys(keys)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			c.Store(int64(i), keySet[i%keys])
			i++
		}
	})
}

// BenchmarkParallelStoreShards runs the BenchmarkParallelStore workload across
// varying shard counts to separate shard-lock contention from the global
// high-water CAS: more shards cut lock contention but every Store still contends
// on the single atomic high-water mark.
func BenchmarkParallelStoreShards(b *testing.B) {
	const keys = 10_000
	for _, shards := range []int{16, 64, 256} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			c := benchCacheShards(b, shards)
			keySet := makeKeys(keys)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					c.Store(int64(i), keySet[i%keys])
					i++
				}
			})
		})
	}
}

// BenchmarkMemoryFootprint reports the heap delta per stored key after
// populating N keys across M windows and forcing a garbage collection. It
// measures the steady-state memory cost of the cache rather than throughput.
func BenchmarkMemoryFootprint(b *testing.B) {
	const (
		keys    = 100_000
		windows = 10
	)
	keySet := makeKeys(keys)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)

		c, err := New(benchConfig())
		if err != nil {
			b.Fatalf("New returned error: %v", err)
		}
		for w := range windows {
			epoch := int64(w * 60)
			for k := range keys {
				c.Store(epoch, keySet[k])
			}
		}

		runtime.GC()
		var after runtime.MemStats
		runtime.ReadMemStats(&after)
		b.ReportMetric(float64(after.HeapAlloc-before.HeapAlloc)/float64(keys), "bytes/key")

		runtime.KeepAlive(c)
		_ = c.Close()
	}
}

// memoryWorkload is one shape of BenchmarkMemoryWorkload: keys distinct keys of
// keyLen bytes, each receiving one event in each of buckets consecutive buckets,
// in a cache that keeps the keys or, with fingerprintKeys, their fingerprints.
type memoryWorkload struct {
	keys            int
	buckets         int
	keyLen          int
	fingerprintKeys bool
}

// workloadConfig is the production configuration BenchmarkMemoryWorkload
// models: 1s precision over a 3h window, so a key holds at most 10,800 buckets.
func workloadConfig() Config {
	return Config{
		Precision:     time.Second,
		WindowSize:    3 * time.Hour,
		EpochUnit:     EpochInSeconds,
		SweepInterval: time.Hour, // keep the janitor out of the measurement.
	}
}

// BenchmarkMemoryWorkload reports the memory a cache costs per key for the
// production workload, key strings included. Unlike BenchmarkMemoryFootprint,
// which builds its keys before the first snapshot and keeps them alive, the keys
// here are built inside the measured region and the benchmark drops every
// reference to them before the final collection, so the map owns them as it
// does in production.
//
// live-B/key is the heap the cache retains after a forced collection. alloc-B/key
// is everything the cache allocated to get there, retained or garbage, without
// the keys and the key slice the benchmark built; it is what the collector has
// to keep up with while the cache fills. Both follow from allocation sizes alone,
// so they do not depend on machine load. The map seeds its hash per instance,
// though, so how a shard's map splits its tables, and with it the map's share,
// can move a little between runs.
//
// The cost is that of a cache filled in order and never pruned: buckets never
// exceeds the window, so nothing expires. ns/op is suppressed, as it would time
// the forced collections and the key construction along with the stores. The
// rows ending in /fingerprint repeat a shape with Config.FingerprintKeys.
func BenchmarkMemoryWorkload(b *testing.B) {
	workloads := []memoryWorkload{
		{keys: 100_000, buckets: 1, keyLen: 36},
		{keys: 100_000, buckets: 10, keyLen: 36},
		{keys: 100_000, buckets: 60, keyLen: 36},
		{keys: 100_000, buckets: 600, keyLen: 36},
		{keys: 1_000, buckets: 10_800, keyLen: 36},
		{keys: 100_000, buckets: 1, keyLen: 16},
		{keys: 100_000, buckets: 10, keyLen: 16},
		{keys: 100_000, buckets: 1, keyLen: 36, fingerprintKeys: true},
		{keys: 100_000, buckets: 10, keyLen: 36, fingerprintKeys: true},
		{keys: 100_000, buckets: 600, keyLen: 36, fingerprintKeys: true},
		{keys: 1_000, buckets: 10_800, keyLen: 36, fingerprintKeys: true},
		{keys: 100_000, buckets: 1, keyLen: 16, fingerprintKeys: true},
		{keys: 100_000, buckets: 10, keyLen: 16, fingerprintKeys: true},
	}
	for _, w := range workloads {
		name := fmt.Sprintf("keys=%d/buckets=%d/keylen=%d", w.keys, w.buckets, w.keyLen)
		if w.fingerprintKeys {
			name += "/fingerprint"
		}
		b.Run(name, func(b *testing.B) {
			for range b.N {
				measureMemoryWorkload(b, w)
			}
			b.ReportMetric(0, "ns/op")
		})
	}
}

// measureMemoryWorkload builds a cache for w and reports its cost per key. The
// snapshots are declared up front so that none of them can be allocated between
// two of the reads.
func measureMemoryWorkload(b *testing.B, w memoryWorkload) {
	b.Helper()
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)

	cfg := workloadConfig()
	cfg.FingerprintKeys = w.fingerprintKeys
	c, err := New(cfg)
	if err != nil {
		b.Fatalf("New returned error: %v", err)
	}
	keyBytes := fillWithOwnedKeys(b, c, w)

	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(c)
	_ = c.Close()

	live := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	allocated := int64(after.TotalAlloc-before.TotalAlloc) - keyBytes
	b.ReportMetric(float64(live)/float64(w.keys), "live-B/key")
	b.ReportMetric(float64(allocated)/float64(w.keys), "alloc-B/key")
}

// fillWithOwnedKeys stores w into c and returns the bytes it allocated for the
// keys and the key slice. The slice is local, so once this returns the cache's
// map holds the only references to the key strings.
//
// Each key receives all its buckets before the next key starts. The memory does
// not depend on that order, only on each key seeing its buckets in order, which
// fixes the appends its slice grows through, and on the order keys first reach
// the map; production interleaves the keys instead, but filling one key at a
// time keeps its slice in the CPU cache and runs the 600-bucket shape in less
// than half the time. The window is wider than any shape, so starting every key
// at the same base never makes an event late. Every Store is checked to have
// counted its event, so a rejected or pruned bucket cannot silently shrink the
// measurement.
func fillWithOwnedKeys(b *testing.B, c *Cache, w memoryWorkload) int64 {
	b.Helper()
	const baseEpoch = 1_700_000_000
	var beforeKeys, afterKeys runtime.MemStats
	runtime.ReadMemStats(&beforeKeys)
	keySet := makeOwnedKeys(w.keys, w.keyLen)
	runtime.ReadMemStats(&afterKeys)

	for _, key := range keySet {
		for bucket := range w.buckets {
			if got := c.Store(baseEpoch+int64(bucket), key); got != bucket+1 {
				b.Fatalf("Store(%d, %q) = %d, want %d", baseEpoch+bucket, key, got, bucket+1)
			}
		}
	}
	return int64(afterKeys.TotalAlloc - beforeKeys.TotalAlloc)
}

// slidingWorkload is one shape of BenchmarkMemoryWorkloadSliding: keys distinct
// 36-byte keys, each receiving one event every period seconds, so that once the
// window is full a key holds window/period buckets.
type slidingWorkload struct {
	keys            int
	period          int
	fingerprintKeys bool
}

// BenchmarkMemoryWorkloadSliding reports what BenchmarkMemoryWorkload does for a
// cache that has been running for longer than its window: every key is filled
// for one window and then keeps receiving events at the same rate for one more,
// so each of its Stores prunes the bucket that has just expired and its bucket
// array settles into the shape it keeps in production. Keys are desynchronized:
// key k stores at the seconds congruent to k modulo period, and all keys share a
// time line, as they do behind a single high-water mark.
//
// live-B/key is the heap the cache retains at the end of the slide, after a
// forced collection, key strings included. slide-alloc-B/key is what the cache
// allocated during the slide alone, retained or garbage: the regrowth a sliding
// window costs once the fill is over. Every Store is checked to return the live
// count the shape implies. The rows ending in /fingerprint repeat a shape with
// Config.FingerprintKeys.
func BenchmarkMemoryWorkloadSliding(b *testing.B) {
	workloads := []slidingWorkload{
		{keys: 1_000, period: 1},
		{keys: 20_000, period: 18},
		{keys: 100_000, period: 180},
		{keys: 100_000, period: 1_080},
		{keys: 20_000, period: 18, fingerprintKeys: true},
	}
	for _, w := range workloads {
		name := fmt.Sprintf("keys=%d/live=%d", w.keys, slidingWindowSeconds/w.period)
		if w.fingerprintKeys {
			name += "/fingerprint"
		}
		b.Run(name, func(b *testing.B) {
			for range b.N {
				measureSlidingWorkload(b, w)
			}
			b.ReportMetric(0, "ns/op")
		})
	}
}

// slidingWindowSeconds is the window of workloadConfig, in seconds.
const slidingWindowSeconds = 3 * 60 * 60

func measureSlidingWorkload(b *testing.B, w slidingWorkload) {
	b.Helper()
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)

	cfg := workloadConfig()
	cfg.FingerprintKeys = w.fingerprintKeys
	c, err := New(cfg)
	if err != nil {
		b.Fatalf("New returned error: %v", err)
	}
	slideAllocated := fillAndSlideWithOwnedKeys(b, c, w)

	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(c)
	_ = c.Close()

	live := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	b.ReportMetric(float64(live)/float64(w.keys), "live-B/key")
	b.ReportMetric(float64(slideAllocated)/float64(w.keys), "slide-alloc-B/key")
}

// fillAndSlideWithOwnedKeys stores two windows of w into c, second by second,
// and returns the bytes allocated during the second one. As in
// fillWithOwnedKeys, the key slice is local, so once this returns the cache's
// map holds the only references to the key strings.
func fillAndSlideWithOwnedKeys(b *testing.B, c *Cache, w slidingWorkload) uint64 {
	b.Helper()
	const baseEpoch = 1_700_000_000
	if slidingWindowSeconds%w.period != 0 {
		b.Fatalf("period %d does not divide the window", w.period)
	}
	keySet := makeOwnedKeys(w.keys, 36)
	storeSeconds(b, c, keySet, w.period, baseEpoch, 0, slidingWindowSeconds)
	var slideStart, slideEnd runtime.MemStats
	runtime.ReadMemStats(&slideStart)
	storeSeconds(b, c, keySet, w.period, baseEpoch, slidingWindowSeconds, 2*slidingWindowSeconds)
	runtime.ReadMemStats(&slideEnd)
	return slideEnd.TotalAlloc - slideStart.TotalAlloc
}

// storeSeconds stores, for every second in [from, to), one event for each key
// whose phase it is, and checks that each Store returns the events the key
// has received within the window: all of them while the window fills, and
// window/period from then on.
func storeSeconds(b *testing.B, c *Cache, keySet []string, period int, baseEpoch int64, from, to int) {
	b.Helper()
	windowEvents := slidingWindowSeconds / period
	for second := from; second < to; second++ {
		for k := second % period; k < len(keySet); k += period {
			want := min(second/period+1, windowEvents)
			if got := c.Store(baseEpoch+int64(second), keySet[k]); got != want {
				b.Fatalf("Store(%d, key %d) = %d, want %d", baseEpoch+int64(second), k, got, want)
			}
		}
	}
}

// countedWorkload is one shape of BenchmarkMemoryWorkloadCounts: keys distinct
// 36-byte keys, each receiving events in buckets seconds spread evenly over the
// window, as many per bucket as mix draws for it.
type countedWorkload struct {
	keys            int
	buckets         int
	mix             countMix
	fingerprintKeys bool
}

// countMix is how many events a bucket receives, by the share of hot keys and
// the counts it draws. The counts are the smallest of each class, as the
// memory of a bucket follows its digits (see compactEntry): a cold count takes
// one compact word, a warm one two and a hot one three, at 3 hours. A hot
// bucket of 4,096 events therefore costs what one of 32,768 or 262,143 does,
// in both encodings, at a fraction of the Stores.
type countMix struct {
	name string
	// hotKeys makes one key in hotKeys hot, and the others cold.
	hotKeys int
	// hotBuckets is the share of a hot key's buckets, in percent, that are hot;
	// the others are cold.
	hotBuckets int
	// warmColdKeys gives the cold keys warm counts instead of cold ones.
	warmColdKeys bool
}

var (
	// worstMix: a quarter of the keys hot in every bucket, the rest cold.
	worstMix = countMix{name: "worst", hotKeys: 4, hotBuckets: 100}
	// peakMix: a quarter of the keys hot in a tenth of their buckets.
	peakMix = countMix{name: "peak", hotKeys: 4, hotBuckets: 10}
	// coldMidMix: worstMix with warm counts on the cold keys.
	coldMidMix = countMix{name: "coldmid", hotKeys: 4, hotBuckets: 100, warmColdKeys: true}
	// hotMix: every key hot in every bucket.
	hotMix = countMix{name: "hot", hotKeys: 1, hotBuckets: 100}
)

// count draws the events of one bucket of key k from state.
func (m countMix) count(k int, state *uint64) int {
	r := splitmix64(state)
	switch hot := k%m.hotKeys == m.hotKeys-1; {
	case hot && int(r%100) < m.hotBuckets:
		return 4_096 + int(r>>8%64) // three digits.
	case m.warmColdKeys:
		return 64 + int(r>>8%32) // two digits.
	}
	events := 1 // a geometric count of mean 3, one digit.
	for r>>8%3 != 0 && events < 63 {
		events++
		r = splitmix64(state)
	}
	return events
}

// BenchmarkMemoryWorkloadCounts reports what BenchmarkMemoryWorkload does for
// keys whose buckets receive many events, which the compact words store in
// more words: a quarter of the keys hot in every bucket or in a tenth of them,
// with cold or warm counts on the rest, and one key hot over a whole window.
// The key counts are small, since every event is one Store: a hot bucket takes
// over 4,000. live-B/key is the heap the cache retains after a forced
// collection, key strings included, and events/key what each key received.
// Every shape is repeated with Config.FingerprintKeys, in the rows ending in
// /fingerprint.
func BenchmarkMemoryWorkloadCounts(b *testing.B) {
	shapes := []countedWorkload{
		{keys: 40, buckets: 600, mix: worstMix},
		{keys: 40, buckets: 600, mix: peakMix},
		{keys: 40, buckets: 600, mix: coldMidMix},
		{keys: 40, buckets: 2_000, mix: worstMix},
		{keys: 40, buckets: 2_000, mix: peakMix},
		{keys: 40, buckets: 2_000, mix: coldMidMix},
		{keys: 1, buckets: slidingWindowSeconds, mix: hotMix},
	}
	for _, fingerprintKeys := range []bool{false, true} {
		for _, w := range shapes {
			w.fingerprintKeys = fingerprintKeys
			name := fmt.Sprintf("keys=%d/buckets=%d/%s", w.keys, w.buckets, w.mix.name)
			if fingerprintKeys {
				name += "/fingerprint"
			}
			b.Run(name, func(b *testing.B) {
				for range b.N {
					measureCountedWorkload(b, w)
				}
				b.ReportMetric(0, "ns/op")
			})
		}
	}
}

func measureCountedWorkload(b *testing.B, w countedWorkload) {
	b.Helper()
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)

	cfg := workloadConfig()
	cfg.FingerprintKeys = w.fingerprintKeys
	c, err := New(cfg)
	if err != nil {
		b.Fatalf("New returned error: %v", err)
	}
	events := fillWithCounts(b, c, w)

	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(c)
	_ = c.Close()

	live := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	b.ReportMetric(float64(live)/float64(w.keys), "live-B/key")
	b.ReportMetric(float64(events)/float64(w.keys), "events/key")
}

// fillWithCounts stores w into c, key by key, and returns the events stored.
// Each Store is checked to return the events the key has received, which the
// window, wider than any shape, never expires.
func fillWithCounts(b *testing.B, c *Cache, w countedWorkload) int {
	b.Helper()
	const baseEpoch = 1_700_000_000
	keySet := makeOwnedKeys(w.keys, 36)
	state := uint64(w.buckets)
	events := 0
	for k, key := range keySet {
		stored := 0
		for bucket := range w.buckets {
			second := baseEpoch + int64(bucket*slidingWindowSeconds/w.buckets)
			for range w.mix.count(k, &state) {
				stored++
				if got := c.Store(second, key); got != stored {
					b.Fatalf("Store(%d, key %d) = %d, want %d", second, k, got, stored)
				}
			}
		}
		events += stored
	}
	return events
}

// BenchmarkStoreSlidingKeys measures Store on keys that each hold about
// buckets live buckets of a sliding 3-hour window: every round moves the mark
// by window/buckets seconds and gives each key one event there, except that a
// share ooo of the events lands up to maxLag seconds in the past, out of order
// but within the window. late/op guards the measurement against events that
// fell out of it.
func BenchmarkStoreSlidingKeys(b *testing.B) {
	for _, buckets := range []int{600, 2_000, 10_800} {
		for _, row := range []struct {
			ooo    int // percent.
			maxLag int64
		}{{0, 0}, {30, 600}, {30, slidingWindowSeconds / 2}} {
			b.Run(fmt.Sprintf("buckets=%d/ooo=%d%%/lag=%d", buckets, row.ooo, row.maxLag), func(b *testing.B) {
				storeSlidingKeys(b, buckets, row.ooo, row.maxLag)
			})
		}
	}
}

func storeSlidingKeys(b *testing.B, buckets, ooo int, maxLag int64) {
	const (
		keys      = 64
		baseEpoch = 1_700_000_000
	)
	c := newBenchCache(b, workloadConfig())
	keySet := makeKeys(keys)
	period := int64(slidingWindowSeconds / buckets)
	lags := make([]int64, 4_096)
	state := uint64(buckets)
	for i := range lags {
		if r := splitmix64(&state); int(r%100) < ooo {
			lags[i] = 1 + int64(r>>8)%maxLag
		}
	}
	epoch := func(i int) int64 { return baseEpoch + int64(i/keys)*period - lags[i%len(lags)] }
	warm := 2 * buckets * keys
	for i := range warm {
		c.Store(epoch(i), keySet[i%keys])
	}
	before := c.Stats()
	runtime.GC()
	b.ReportAllocs()
	b.ResetTimer()
	for i := warm; i < warm+b.N; i++ {
		c.Store(epoch(i), keySet[i%keys])
	}
	b.StopTimer()
	b.ReportMetric(float64(c.Stats().Late-before.Late)/float64(b.N), "late/op")
}

// makeOwnedKeys returns n distinct, deterministic keys of keyLen bytes, each its
// own allocation as a key decoded from a request would be. A 36-byte key is
// formatted like a UUID; any other length is plain hex. The digits come from a
// splitmix64 sequence so the keys look random to the map and the shard hash.
func makeOwnedKeys(n, keyLen int) []string {
	keys := make([]string, n)
	buf := make([]byte, keyLen)
	state := uint64(0)
	for i := range keys {
		fillKey(buf, &state)
		keys[i] = string(buf)
	}
	return keys
}

// fillKey writes the next key into buf, advancing state.
func fillKey(buf []byte, state *uint64) {
	const hexDigits = "0123456789abcdef"
	uuidLike := len(buf) == 36
	var word uint64
	for i := range buf {
		if uuidLike && (i == 8 || i == 13 || i == 18 || i == 23) {
			buf[i] = '-'
			continue
		}
		if i%16 == 0 {
			word = splitmix64(state)
		}
		buf[i] = hexDigits[word&0xf]
		word >>= 4
	}
}

func splitmix64(state *uint64) uint64 {
	*state += 0x9e3779b97f4a7c15
	z := *state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func makeKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%d", i)
	}
	return keys
}

// makeJitter returns n deterministic backward offsets in [0, 1800) seconds,
// used to synthesize out-of-order-but-still-live events from a monotonic index.
func makeJitter(n int) []int64 {
	r := rand.New(rand.NewSource(1))
	jitter := make([]int64, n)
	for i := range jitter {
		jitter[i] = r.Int63n(1800)
	}
	return jitter
}

func populate(c *Cache, keySet []string) {
	const epoch = 1_000_000
	for _, key := range keySet {
		c.Store(epoch, key)
	}
}

// BenchmarkStoreHotKeySameBucket is the regression case for same-bucket
// inserts: every event lands in one Precision bucket on one key, so an insert
// that stored one timestamp per event would grow the entry with b.N. With events
// counted in their bucket, the cost is an increment and must stay
// b.N-independent, as must the memory.
func BenchmarkStoreHotKeySameBucket(b *testing.B) {
	const epoch = 1_000_000
	c := benchCache(b)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		c.Store(epoch, "hot")
	}
}

// BenchmarkStoreMediumCardinalitySameBucket spreads the same-bucket workload
// over a realistic number of keys: the epoch never advances, so nothing expires
// and each key keeps counting into its single bucket, while the round-robin
// over the key set adds map and CPU-cache misses the single-key benchmark
// hides.
func BenchmarkStoreMediumCardinalitySameBucket(b *testing.B) {
	const epoch = 1_000_000
	for _, keys := range []int{100, 1_000, 10_000} {
		b.Run(fmt.Sprintf("keys=%d", keys), func(b *testing.B) {
			c := benchCache(b)
			keySet := makeKeys(keys)
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				c.Store(epoch, keySet[i%keys])
			}
		})
	}
}

// BenchmarkStoreHotKeyNanos models the production hot-key rate: nanosecond
// epochs advancing 50µs per op on a single key, so ~20k events share each 1s
// bucket and the 300s window holds at most 300 buckets however many events land
// in them. The window slides, so entries stay bounded and per-op cost is
// b.N-independent.
func BenchmarkStoreHotKeyNanos(b *testing.B) {
	storeHotKeyNanos(b, 300*time.Second)
}

// BenchmarkStoreHotKeyWindows is BenchmarkStoreHotKeyNanos over longer
// windows. At 3 hours the compact words hold the ~20k events of a bucket in
// three 6-bit digits, so the newest bucket carries into its second digit every
// 64 events and into its third every 4,096: the multi-digit path a hot key
// takes, which the 300 s window, with 11-bit digits, takes in two.
func BenchmarkStoreHotKeyWindows(b *testing.B) {
	for _, window := range []time.Duration{3 * time.Hour} {
		b.Run(fmt.Sprintf("window=%s", window), func(b *testing.B) {
			storeHotKeyNanos(b, window)
		})
	}
}

func storeHotKeyNanos(b *testing.B, window time.Duration) {
	const (
		baseEpoch     = 1_700_000_000 * int64(time.Second)
		nanosPerEvent = 50_000
	)
	c := newBenchCache(b, Config{
		Precision:     time.Second,
		WindowSize:    window,
		EpochUnit:     EpochInNanos,
		SweepInterval: time.Hour, // keep the janitor out of the measurement.
	})
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		c.Store(baseEpoch+int64(i)*nanosPerEvent, "hot")
	}
}

// BenchmarkPruneCopyThreshold is the measurement behind pruneCopyMaxLen. Each
// key receives one event per second and is pruned on every Store, so the
// survivor run is the window length in buckets: sweeping the window sweeps the
// entry sizes on both sides of the threshold. Its name is deliberately outside
// the Store/Get/Sweep/Memory families, so it stays out of throughput comparisons
// and is run on purpose when the threshold is retuned.
func BenchmarkPruneCopyThreshold(b *testing.B) {
	const keys = 8
	for _, windowSeconds := range []int{60, 130, 200, 300, 600, 3600} {
		b.Run(fmt.Sprintf("buckets=%d", windowSeconds), func(b *testing.B) {
			c := newBenchCache(b, Config{
				Precision:     time.Second,
				WindowSize:    time.Duration(windowSeconds) * time.Second,
				EpochUnit:     EpochInSeconds,
				SweepInterval: time.Hour, // keep the janitor out of the measurement.
			})
			keySet := makeKeys(keys)
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				c.Store(int64(i/keys), keySet[i%keys])
			}
		})
	}
}

// highWaterSink keeps the loop below from being optimized away: HighWater is a
// single atomic load whose result is otherwise unused.
var highWaterSink int64

// BenchmarkHighWater measures the diagnostics read. Its name is deliberately
// outside the Store/Get/Sweep/Memory families, like BenchmarkPruneCopyThreshold,
// so it stays out of the throughput comparisons saved by test-bench-save.
func BenchmarkHighWater(b *testing.B) {
	c := benchCache(b)
	c.Store(1_700_000_000, "hot")
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		highWaterSink, _ = c.HighWater()
	}
}

// statsSink keeps the loop below from being optimized away: Stats returns a
// value that is otherwise unused.
var statsSink Stats

// BenchmarkStats measures the diagnostics snapshot at the shard count the
// README recommends for concurrent writers, since its cost is one pass over the
// shards and grows with them, not with the keys. Its name is deliberately
// outside the Store/Get/Sweep/Memory families, like BenchmarkHighWater, so it
// stays out of the throughput comparisons saved by test-bench-save.
func BenchmarkStats(b *testing.B) {
	const (
		shards = 256
		keys   = 10_000
	)
	c := benchCacheShards(b, shards)
	populate(c, makeKeys(keys))
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		statsSink = c.Stats()
	}
}

// benchFutureConfig arms the future guard with a clock parked far beyond every
// epoch the benchmarks use, so the measurements cover the cost of the guard on
// accepted events rather than its rejection path.
func benchFutureConfig() Config {
	const clockFarAhead = int64(1) << 40
	cfg := benchConfig()
	cfg.MaxFutureSkew = 5 * time.Minute
	cfg.Clock = func() int64 { return clockFarAhead }
	return cfg
}

// BenchmarkStoreFutureReject measures the rejection fast path of the guard:
// every op is dated an hour past a clock five minutes tolerant, so it is refused
// before any shard, CAS or map lookup is touched.
func BenchmarkStoreFutureReject(b *testing.B) {
	const now = 1_700_000_000
	cfg := benchConfig()
	cfg.MaxFutureSkew = 5 * time.Minute
	cfg.Clock = func() int64 { return now }
	c := newBenchCache(b, cfg)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		c.Store(now+3600, "future")
	}
}

// BenchmarkStoreAdvancingHighWater is the worst case for the guard: every op
// opens a new bucket, so every op advances the high-water mark and pays a clock
// call. The skew=off arm is the same workload without the guard, so the pair
// prices the clock call itself.
func BenchmarkStoreAdvancingHighWater(b *testing.B) {
	cases := []struct {
		name string
		cfg  Config
	}{
		{"skew=off", benchConfig()},
		{"skew=on", benchFutureConfig()},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			c := newBenchCache(b, tc.cfg)
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				c.Store(int64(i), "advancing")
			}
		})
	}
}

// BenchmarkStoreSteadyStateWithSkew mirrors BenchmarkStoreSteadyState with the
// guard armed, so the two can be compared directly: the guard must not move the
// steady-state storage cost.
func BenchmarkStoreSteadyStateWithSkew(b *testing.B) {
	for _, keys := range []int{1_000, 10_000, 100_000} {
		b.Run(fmt.Sprintf("keys=%d", keys), func(b *testing.B) {
			c := newBenchCache(b, benchFutureConfig())
			keySet := makeKeys(keys)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				c.Store(int64(i), keySet[i%keys])
			}
		})
	}
}

// BenchmarkStoreFingerprint and BenchmarkGetFingerprint time the rows of the
// README's FingerprintKeys table, each in both modes, so the two columns come
// from one binary. Keys of 9 bytes are those of StoreManyKeys; 36-byte keys are
// UUID-like, where the default mode's FNV-1a costs more than the two maphash
// passes of a fingerprint.
func BenchmarkStoreFingerprint(b *testing.B) {
	const keys = 100_000
	for _, fingerprint := range []bool{false, true} {
		for _, keyLen := range []int{9, 36} {
			b.Run(fmt.Sprintf("fingerprint=%t/keylen=%d", fingerprint, keyLen), func(b *testing.B) {
				cfg := benchConfig()
				cfg.FingerprintKeys = fingerprint
				c := newBenchCache(b, cfg)
				keySet := makeKeys(keys)
				if keyLen != 9 {
					keySet = makeOwnedKeys(keys, keyLen)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					c.Store(int64(i), keySet[i%keys])
				}
			})
		}
		b.Run(fmt.Sprintf("fingerprint=%t/hotkey", fingerprint), func(b *testing.B) {
			const (
				baseEpoch     = 1_700_000_000 * int64(time.Second)
				nanosPerEvent = 50_000
			)
			c := newBenchCache(b, Config{
				Precision:       time.Second,
				WindowSize:      300 * time.Second,
				EpochUnit:       EpochInNanos,
				SweepInterval:   time.Hour,
				FingerprintKeys: fingerprint,
			})
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				c.Store(baseEpoch+int64(i)*nanosPerEvent, "hot")
			}
		})
	}
}

func BenchmarkGetFingerprint(b *testing.B) {
	const (
		keys      = 100_000
		liveEpoch = 1_000_000
	)
	for _, fingerprint := range []bool{false, true} {
		b.Run(fmt.Sprintf("fingerprint=%t", fingerprint), func(b *testing.B) {
			cfg := benchConfig()
			cfg.FingerprintKeys = fingerprint
			c := newBenchCache(b, cfg)
			keySet := makeKeys(keys)
			populate(c, keySet)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				c.Get(liveEpoch, keySet[i%keys])
			}
		})
	}
}
