//go:build crashtest

package crash

import (
	"os"
	"strconv"
	"strings"
	"sync"
)

var (
	mu   sync.Mutex
	hits int
)

// Point stops the program with no cleanup when BURST_CRASH_AT names it.
// "after-store:3" stops at the third time.
func Point(name string) {
	want, nth, _ := strings.Cut(os.Getenv("BURST_CRASH_AT"), ":")
	if want != name {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	hits++
	if n, _ := strconv.Atoi(nth); hits >= n {
		os.Exit(137)
	}
}
