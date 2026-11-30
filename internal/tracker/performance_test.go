package tracker

import "testing"

func TestRetirementTrackerEpochGapKeepsPendingAndRestore(t *testing.T) {
	tr := New()
	tr.Process(map[int][2]int64{1: {100, 200}}, nil, 0)
	tr.Process(map[int][2]int64{1: {125, 250}}, nil, 0)
	first := tr.FlushTraffic()
	tr.Process(nil, nil, 0)
	if len(tr.lastSeen) != 0 {
		t.Fatal("retirement did not discard old baseline")
	}
	tr.Process(map[int][2]int64{1: {300, 400}}, nil, 0)
	tr.RestoreTraffic(first)
	if got := tr.FlushTraffic()[1]; got != [2]int64{425, 650} {
		t.Fatalf("epoch/restore accounting: %v", got)
	}
}

func BenchmarkRetirementTrackerChurn(b *testing.B) {
	tr := New()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		tr.Process(map[int][2]int64{i%10000 + 1: {10, 20}}, nil, 0)
		tr.Process(nil, nil, 0)
		tr.FlushTraffic()
	}
}
