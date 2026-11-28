//go:build !race

package slidingcache

// raceEnabled reports whether the tests run under the race detector, whose
// instrumentation allocates on its own and so breaks allocation counts.
const raceEnabled = false
