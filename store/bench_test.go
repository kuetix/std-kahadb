package store

import (
	"fmt"
	"testing"
)

func BenchmarkQueuePushPop(b *testing.B) {
	d, _ := Open(Options{Dir: b.TempDir()}) // default: interval sync
	defer d.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.LPush("q", fmt.Sprint(i))
		d.RPop("q")
	}
}

func BenchmarkSetGetOffloaded(b *testing.B) {
	d, _ := Open(Options{Dir: b.TempDir()})
	defer d.Close()
	v := fmt.Sprintf("%01000d", 1)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k := fmt.Sprint(i % 1000)
		d.Set(k, v+k, 0)
		d.Get(k)
	}
}
