package slidingcache

import "hash/maphash"

// fingerprint is the 128-bit digest a Cache built with Config.FingerprintKeys
// keys its shard maps by instead of the key string. It holds no pointer, so the
// maps it keys neither retain the key nor give the collector a string to scan.
type fingerprint struct {
	hi, lo uint64
}

// fingerprintFunc maps a key onto its fingerprint. It must be deterministic for
// the lifetime of the Cache, like HashFunc.
type fingerprintFunc func(key string) fingerprint

// newKeyFingerprinter returns the fingerprint of a new Cache: two maphash
// passes over the key under seeds of their own, drawn for this Cache alone, so
// each half is an independent 64-bit hash and two caches fingerprint a key
// differently.
func newKeyFingerprinter() fingerprintFunc {
	hiSeed, loSeed := maphash.MakeSeed(), maphash.MakeSeed()
	return func(key string) fingerprint {
		return fingerprint{hi: maphash.String(hiSeed, key), lo: maphash.String(loSeed, key)}
	}
}

// fingerprintedShards is the state of a Cache built with
// Config.FingerprintKeys: its fingerprint function and its shards, of which New
// sets exactly one slice, as the layout decides: compact 2-byte, 4-byte or
// 8-byte words, as for keys held as strings. It lives behind a single pointer
// so that Cache keeps its size and layout whatever the mode.
type fingerprintedShards struct {
	fingerprint fingerprintFunc
	compact     []*compactFingerprintShard
	narrow      []*shard[uint32, fingerprint]
	wide        []*shard[uint64, fingerprint]
}

// newFingerprintedShards returns the fingerprinted shards of layout and the
// rejection counters' index over them.
func newFingerprintedShards(count int, layout bucketLayout, windowBuckets int) (*fingerprintedShards, []*shardRejects) {
	f := &fingerprintedShards{fingerprint: newKeyFingerprinter()}
	switch {
	case layout.fitsCompactWords():
		f.compact = newCompactFingerprintShards(count, layout, windowBuckets)
		return f, rejectsOf(f.compact)
	case layout.fitsNarrowWords():
		f.narrow = newShards[uint32, fingerprint](count, layout, windowBuckets)
		return f, rejectsOf(f.narrow)
	default:
		f.wide = newShards[uint64, fingerprint](count, layout, windowBuckets)
		return f, rejectsOf(f.wide)
	}
}

func (f *fingerprintedShards) addTo(stats *Stats) {
	for _, s := range f.compact {
		s.addTo(stats)
	}
	for _, s := range f.narrow {
		s.addTo(stats)
	}
	for _, s := range f.wide {
		s.addTo(stats)
	}
}

func (f *fingerprintedShards) sweep(cutoff int64) {
	for _, s := range f.compact {
		s.sweep(cutoff)
	}
	for _, s := range f.narrow {
		s.sweep(cutoff)
	}
	for _, s := range f.wide {
		s.sweep(cutoff)
	}
}

// fingerprintRoute returns the fingerprint of key and the shard that holds it.
// The shard comes from the custom hash when WithHashFunc installed one, and
// otherwise from the fingerprint's own bits, which saves hashing the key a
// third time. Keys that share a fingerprint therefore share a shard, and so
// a map entry, unless a custom hash sends them apart.
func (c *Cache) fingerprintRoute(key string) (fingerprint, uint64) {
	fp := c.fingerprinted.fingerprint(key)
	if c.hash == nil {
		return fp, fp.lo & c.shardMask
	}
	return fp, c.hash(key) & c.shardMask
}

func (c *Cache) storeFingerprinted(key string, timestamp int64) int {
	fp, i := c.fingerprintRoute(key)
	f := c.fingerprinted
	if f.compact != nil {
		return f.compact[i].store(fp, timestamp, &c.highWater, c.windowSize)
	}
	if f.narrow != nil {
		return f.narrow[i].store(fp, timestamp, &c.highWater, c.windowSize)
	}
	return f.wide[i].store(fp, timestamp, &c.highWater, c.windowSize)
}

func (c *Cache) countFingerprinted(key string, cutoff int64) int {
	fp, i := c.fingerprintRoute(key)
	f := c.fingerprinted
	if f.compact != nil {
		return f.compact[i].count(fp, cutoff)
	}
	if f.narrow != nil {
		return f.narrow[i].count(fp, cutoff)
	}
	return f.wide[i].count(fp, cutoff)
}
