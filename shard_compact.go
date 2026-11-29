package slidingcache

import "sync/atomic"

// compactShard is a shard of compact entries (see compactEntry): it keeps them
// in the map of a shard[uint16, string], as entry[uint16], and replaces its
// store, count and sweep, which cannot read them. The other methods of shard
// apply as they are.
//
// store and count spell out the steps the shard methods delegate to entry, so
// that their common paths run without a call: an event repeating or following
// the newest bucket, a long key dropping its oldest bucket as it slides, a key
// restarting after a window of silence, and a Get that finds every bucket
// alive.
type compactShard struct {
	shard[uint16, string]
}

func newCompactShards(count int, layout bucketLayout, windowBuckets int) []*compactShard {
	shards := make([]*compactShard, count)
	for i := range shards {
		shards[i] = &compactShard{shard[uint16, string]{
			layout:        layout,
			windowBuckets: windowBuckets,
			keys:          make(map[string]*entry[uint16]),
		}}
	}
	return shards
}

// store is shard.store for compact entries.
func (s *compactShard) store(key string, timestamp int64, highWater *atomic.Int64, windowSize int64) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	cutoff := cutoffFor(highWater.Load(), windowSize)
	if timestamp <= cutoff {
		s.counters.late++
		return LateEvent
	}

	s.counters.accepted++

	l := s.layout
	e, ok := s.keys[key]
	if !ok {
		s.keys[key] = newCompactEntry(l, timestamp, cutoff).asEntry()
		s.trackPeak()
		return 1
	}

	ce := asCompact(e)
	if ce.oldestExpired(l, cutoff) {
		switch {
		case cap(ce.buckets) <= entryReallocMinCap && ce.newestTime(l) <= cutoff:
			// Every bucket expired: the array is kept, as entry.prune keeps it,
			// for the event about to refill it.
			ce.total, ce.base = 1, l.baseFor(cutoff)
			ce.restartInPlace(l, timestamp)
			return 1
		case ce.slidesForward() && ce.onlyOldestWordExpired(l, ce.oldestTime(l), cutoff):
			ce.dropOldestWord(l)
		default:
			ce.pruneExpired(l, cutoff)
		}
	}
	ce.base = l.baseFor(cutoff)
	ce.total++
	if offset := l.offsetWord(timestamp); !ce.inNewestBlock(l, timestamp) ||
		!ce.incrementNewest(l, offset) && !ce.appendNewest(offset) {
		ce.recordSlow(l, timestamp, s.windowBuckets)
	}
	return ce.retained(l)
}

// count is shard.count for compact entries.
func (s *compactShard) count(key string, cutoff int64) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.keys[key]
	if !ok {
		s.counters.getMiss++
		return 0
	}
	s.counters.getHit++
	if ce := asCompact(e); !ce.exact() || !ce.allAlive(s.layout, cutoff) {
		return ce.liveCount(s.layout, cutoff)
	}
	return int(e.total)
}

// sweep is shard.sweep for compact entries.
func (s *compactShard) sweep(cutoff int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for key, e := range s.keys {
		ce := asCompact(e)
		ce.prune(s.layout, cutoff)
		if ce.empty() {
			delete(s.keys, key)
		}
	}
	s.compactIfSparse()
}
