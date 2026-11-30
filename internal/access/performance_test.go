package access

import (
	"fmt"
	"sync/atomic"
	"testing"
)

func BenchmarkCollectorParallelUsers(b *testing.B) {
	for _, users := range []int{1, 64, 1024} {
		b.Run(fmt.Sprint(users), func(b *testing.B) {
			c := NewCollector(Config{Enabled: true, MaxEntries: 10000})
			var next atomic.Int64
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				f := c.NewFlow(int(next.Add(1)-1)%users+1, Target{IP: "192.0.2.1", Port: 443, Network: "tcp"})
				for pb.Next() {
					f.Add(1024, 2048)
				}
			})
		})
	}
}
