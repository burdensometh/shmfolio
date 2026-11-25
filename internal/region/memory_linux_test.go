package region

import (
	"strings"
	"testing"
)

func TestMemoryReportIncludesOnlyMatchingSegments(t *testing.T) {
	fake := `1000-2000 r--s 00000000 00:11 30 /first
Rss:                  12 kB
Pss:                   3 kB
2000-3000 r--s 00000000 00:11 40 /ring
Rss:                   4 kB
Pss:                   2 kB
Shared_Clean:          4 kB
3000-4000 r--s 00001000 00:11 40 /ring
Rss:                   4 kB
Pss:                   1 kB
Shared_Dirty:          4 kB
4000-9000 r--s 00000000 00:11 45 /last
Rss:                  20 kB
`
	out, err := parseMemory(strings.NewReader(fake), 0x2000, 0x4000)
	if err != nil || out.Segments != 2 || out.ResidentBytes != 8192 ||
		out.ProportionalBytes != 3072 || out.SharedCleanBytes != 4096 || out.SharedDirtyBytes != 4096 {
		t.Fatalf("unmatched segment got included: %+v %v", out, err)
	}
}
