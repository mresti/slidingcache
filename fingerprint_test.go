package slidingcache

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"
	"weak"
)

// withFingerprint replaces the fingerprint function of a Cache built with
// Config.FingerprintKeys, which is how a test makes keys collide: the seeds of
// the real one are drawn at random and cannot be chosen.
func withFingerprint(fn fingerprintFunc) Option {
	return func(c *Cache) error {
		if c.fingerprinted == nil {
			return errors.New("withFingerprint requires Config.FingerprintKeys")
		}
		c.fingerprinted.fingerprint = fn
		return nil
	}
}

func newFingerprintTestCache(t *testing.T, cfg Config, opts ...Option) *Cache {
	t.Helper()
	cfg.FingerprintKeys = true
	if cfg.SweepInterval == 0 {
		cfg.SweepInterval = time.Hour
	}
	c, err := New(cfg, opts...)
	if err != nil {
		t.Fatalf("New(%+v) returned error: %v", cfg, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// TestFingerprintKeysKeepsOnlyFingerprintedShards checks that the mode swaps
// the shards at every word width instead of adding to them, so every operation
// takes one path.
func TestFingerprintKeysKeepsOnlyFingerprintedShards(t *testing.T) {
	cases := []struct {
		name  string
		cfg   Config
		width string
	}{
		{"compact words", Config{Precision: time.Second, WindowSize: 3 * time.Hour}, "2-byte"},
		{"4-byte words", Config{Precision: time.Second, WindowSize: 24 * time.Hour}, "4-byte"},
		{"8-byte words", Config{Precision: time.Second, WindowSize: 300 * time.Second, CountBits: 8}, "8-byte"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newFingerprintTestCache(t, tc.cfg)
			if c.compactShards != nil || c.narrowShards != nil || c.wide != nil {
				t.Fatal("a fingerprinting cache also holds shards keyed by the key string")
			}
			f := c.fingerprinted
			set := map[string]bool{"2-byte": f.compact != nil, "4-byte": f.narrow != nil, "8-byte": f.wide != nil}
			for width, ok := range set {
				if ok != (width == tc.width) {
					t.Fatalf("shards set by width = %v, want only %s", set, tc.width)
				}
			}
			if got := len(c.rejects); got != defaultShards {
				t.Fatalf("rejection counters of %d shards, want %d", got, defaultShards)
			}
		})
	}
}

// TestFingerprintKeysReleasesTheKeyStrings is the point of the mode: once the
// caller drops a key it stored, the default cache still holds the string and a
// fingerprinting one does not, while both keep counting the key.
func TestFingerprintKeysReleasesTheKeyStrings(t *testing.T) {
	const key = "3f2a9c1e-8b7d-4e6f-a5c4-1d0e9f8a7b6c" // 36 bytes: past the tiny allocator.
	for _, tc := range []struct {
		name            string
		fingerprintKeys bool
	}{
		{"default", false},
		{"fingerprint", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := secondsConfig()
			cfg.FingerprintKeys = tc.fingerprintKeys
			c := newTestCache(t, cfg)

			stored := storeOwnedCopy(c, key)
			runtime.GC()

			if retained := stored.Value() != nil; retained == tc.fingerprintKeys {
				t.Fatalf("key string retained after a collection = %t, want %t", retained, !tc.fingerprintKeys)
			}
			if got := c.Get(1000, key); got != 1 {
				t.Fatalf("Get after the caller dropped its key = %d, want 1", got)
			}
		})
	}
}

// storeOwnedCopy stores one event for a heap copy of key, as a key decoded from
// a request would be, and returns a weak pointer to the copy's bytes. The copy
// is local, so once this returns only the cache can keep it alive.
func storeOwnedCopy(c *Cache, key string) weak.Pointer[byte] {
	owned := strings.Clone(key)
	c.Store(1000, owned)
	return weak.Make(unsafe.StringData(owned))
}

// TestKeysSharingAFingerprintCountAsOne forces two stored keys and one never
// stored onto one fingerprint and replays a random sequence against the
// reference model, on every compact layout and on 4-byte words: each colliding
// key reads the events of both, which is never less than its own, the other
// keys keep their exact counts, and Stats counts the colliding keys once.
func TestKeysSharingAFingerprintCountAsOne(t *testing.T) {
	cfg := Config{
		Precision:       time.Second,
		WindowSize:      60 * time.Second,
		EpochUnit:       EpochInSeconds,
		FingerprintKeys: true,
	}
	for _, layout := range append(compactTestLayouts(cfg), cfg.bucketLayout()) {
		name := "4-byte"
		if layout.fitsCompactWords() {
			name = fmt.Sprintf("compact/blockShift=%d", layout.blockShift())
		}
		t.Run(name, func(t *testing.T) {
			requireCollidingKeysCountAsOne(t, cfg, layout)
		})
	}
}

func requireCollidingKeysCountAsOne(t *testing.T, cfg Config, layout bucketLayout) {
	t.Helper()
	const (
		steps  = 2_000
		origin = 1_000_000
	)
	windowSize := int64(cfg.WindowSize / time.Second)
	colliding := []string{"a", "b", "never-stored"}
	exact := []string{"c", "d"}
	shared := fingerprint{hi: 1, lo: 2}
	seeded := newKeyFingerprinter()
	collide := func(key string) fingerprint {
		if key == colliding[0] || key == colliding[1] || key == colliding[2] {
			return shared
		}
		return seeded(key)
	}
	c := newTestCacheWithLayout(t, cfg, layout, withFingerprint(collide))
	model := newWindowModel(1, windowSize, c.layout)
	merged := func() int { return model.count(colliding[0]) + model.count(colliding[1]) }

	rng := rand.New(rand.NewPCG(1, 2))
	for step := range steps {
		epoch := origin + int64(step)/4 + rng.Int64N(2*windowSize) - windowSize
		key := []string{colliding[0], colliding[1], exact[0], exact[1]}[rng.IntN(4)]
		want := model.store(epoch, key)
		if want != LateEvent && key != exact[0] && key != exact[1] {
			want = merged()
		}
		if got := c.Store(epoch, key); got != want {
			t.Fatalf("step %d: Store(%d, %s) = %d, want %d", step, epoch, key, got, want)
		}
	}

	for _, key := range colliding {
		if got, want := c.Get(model.highWater, key), merged(); got != want || got < model.count(key) {
			t.Fatalf("Get(%s) = %d, want the %d events of both stored colliding keys", key, got, want)
		}
	}
	for _, key := range exact {
		if got, want := c.Get(model.highWater, key), model.count(key); got != want {
			t.Fatalf("Get(%s) = %d, want %d", key, got, want)
		}
	}
	if got := c.Stats().Keys; got != 3 {
		t.Fatalf("Keys = %d, want 3: the colliding pair once, and the two other keys", got)
	}
}

// TestFingerprintKeysWithCustomHashRoutesByTheHash checks that WithHashFunc
// keeps deciding the shard in fingerprint mode, and that keys sharing a
// fingerprint stay apart when the hash routes them to different shards.
func TestFingerprintKeysWithCustomHashRoutesByTheHash(t *testing.T) {
	cfg := secondsConfig()
	cfg.Shards = 4
	byFirstByte := func(key string) uint64 { return uint64(key[0]) }
	sameFingerprint := func(string) fingerprint { return fingerprint{hi: 7, lo: 7} }
	c := newFingerprintTestCache(t, cfg, WithHashFunc(byFirstByte), withFingerprint(sameFingerprint))

	c.Store(1000, "a") // shard 1
	c.Store(1000, "a")
	c.Store(1000, "b") // shard 2
	c.Store(1000, "e") // shard 1, with "a"

	if got := c.shardSizes(); got[0] != 0 || got[1] != 1 || got[2] != 1 || got[3] != 0 {
		t.Fatalf("shard sizes = %v, want [0 1 1 0]", got)
	}
	for key, want := range map[string]int{"a": 3, "e": 3, "b": 1} {
		if got := c.Get(1000, key); got != want {
			t.Fatalf("Get(%s) = %d, want %d", key, got, want)
		}
	}
}

// TestCachesFingerprintKeysDifferently pins the per-cache seeds: a cache
// fingerprints a key the same way for its whole life, another cache
// differently, and the two halves of one fingerprint are not one hash twice.
func TestCachesFingerprintKeysDifferently(t *testing.T) {
	first := newFingerprintTestCache(t, secondsConfig()).fingerprinted.fingerprint
	second := newFingerprintTestCache(t, secondsConfig()).fingerprinted.fingerprint

	for _, key := range []string{"", "k", "key-1", strings.Repeat("x", 300)} {
		fp := first(key)
		if again := first(key); again != fp {
			t.Fatalf("fingerprint of %q changed from %+v to %+v", key, fp, again)
		}
		other := second(key)
		if other.hi == fp.hi || other.lo == fp.lo {
			t.Fatalf("two caches share a half of the fingerprint of %q: %+v and %+v", key, fp, other)
		}
		if fp.hi == fp.lo {
			t.Fatalf("fingerprint of %q has equal halves %+v", key, fp)
		}
	}
}

// TestFingerprintKeysSweepsAndCompacts runs the janitor's work in fingerprint
// mode: a sweep drops the keys whose events all expired, Stats.Keys follows,
// and the map that held them is rebuilt smaller.
func TestFingerprintKeysSweepsAndCompacts(t *testing.T) {
	const keys = 4000 // above mapCompactMinPeak so compaction can trigger.
	c := newFingerprintTestCache(t, Config{Precision: time.Second, WindowSize: 10 * time.Second, Shards: 1})
	for k := range keys {
		c.Store(1000, fmt.Sprintf("key-%d", k))
	}
	shard := c.fingerprinted.compact[0] // a 10s window gets compact words.
	if got := c.Stats().Keys; got != keys {
		t.Fatalf("Keys = %d, want %d", got, keys)
	}

	c.Store(1_000_000, "survivor")
	c.sweep()

	if got := c.Stats().Keys; got != 1 || shard.peak != 1 {
		t.Fatalf("after the sweep Keys = %d and peak = %d, want both 1", got, shard.peak)
	}
	if got := c.Get(1_000_000, "survivor"); got != 1 {
		t.Fatalf("Get(survivor) = %d, want 1", got)
	}
}

// TestFingerprintKeysStoreAndGetDoNotAllocate keeps the mode to the default's
// zero allocations per call on keys the cache already holds.
func TestFingerprintKeysStoreAndGetDoNotAllocate(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	const keys = 64
	c := newFingerprintTestCache(t, secondsConfig())
	keySet := makeKeys(keys)
	for _, key := range keySet {
		c.Store(1000, key)
	}

	objects, _ := allocationsOf(func() {
		for i := range 10_000 {
			c.Store(1000, keySet[i%keys])
			c.Get(1000, keySet[i%keys])
		}
	})
	if objects != 0 {
		t.Fatalf("10,000 Stores and Gets allocated %d objects, want 0", objects)
	}
}

// TestFingerprintKeysUnderConcurrency stores from several goroutines into
// shared keys and checks, under -race, that every event is counted once.
func TestFingerprintKeysUnderConcurrency(t *testing.T) {
	const (
		workers   = 8
		keys      = 100
		perWorker = 2_000
	)
	c := newFingerprintTestCache(t, secondsConfig())

	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range perWorker {
				key := fmt.Sprintf("key-%d", (worker+i)%keys)
				if got := c.Store(1000, key); got < 1 {
					t.Errorf("Store(%s) = %d, want a count", key, got)
					return
				}
				c.Get(1000, key)
			}
		}(w)
	}
	wg.Wait()

	total := 0
	for k := range keys {
		total += c.Get(1000, fmt.Sprintf("key-%d", k))
	}
	if total != workers*perWorker {
		t.Fatalf("keys hold %d events, want %d", total, workers*perWorker)
	}
	if got := c.Stats().Keys; got != keys {
		t.Fatalf("Keys = %d, want %d", got, keys)
	}
}
