package collector

import (
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
)

// newBareCollector returns a Collector with just the fields the helpers
// under test need. We skip New() because its wiring assumes a real
// meter.Client and sink, neither of which these unit tests exercise.
func newBareCollector(consecThreshold, pdcZeroThreshold int) *Collector {
	return &Collector{
		cfg: Config{
			ConsecutiveFailureThreshold: consecThreshold,
			PDCZeroDropThreshold:        pdcZeroThreshold,
		},
		log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func TestConsecutiveFailureHookFiresAtThreshold(t *testing.T) {
	var fired atomic.Uint32
	c := newBareCollector(5, 3)
	c.OnConsecutiveFailure = func(n uint32) { fired.Add(1) }

	for range 4 {
		c.recordFailure()
	}
	if fired.Load() != 0 {
		t.Fatalf("hook fired before threshold: fired=%d", fired.Load())
	}

	c.recordFailure() // 5th → should fire exactly once
	if got := fired.Load(); got != 1 {
		t.Fatalf("hook fired %d times, want 1", got)
	}

	// Keep failing — hook must NOT re-fire for 6, 7, …
	for range 10 {
		c.recordFailure()
	}
	if got := fired.Load(); got != 1 {
		t.Fatalf("hook fired %d times after extra failures, want 1", got)
	}
}

func TestRecordSuccessResetsCounter(t *testing.T) {
	var fired atomic.Uint32
	c := newBareCollector(3, 3)
	c.OnConsecutiveFailure = func(n uint32) { fired.Add(1) }

	c.recordFailure()
	c.recordFailure()
	c.recordSuccess()
	// Counter back to 0 — need another 3 failures to fire again.
	c.recordFailure()
	c.recordFailure()
	if fired.Load() != 0 {
		t.Fatalf("hook fired prematurely after reset")
	}
	c.recordFailure() // 3rd since reset
	if fired.Load() != 1 {
		t.Fatalf("hook did not fire after reset+3 failures")
	}
}

func TestPDCZeroStreakDropsAtThreshold(t *testing.T) {
	c := newBareCollector(5, 3)
	const epc byte = 0xE9

	// 1st and 2nd PDC=0 should not drop.
	c.recordPDCZero(epc)
	if !c.supports(epc) {
		t.Fatalf("EPC dropped after 1 PDC=0")
	}
	c.recordPDCZero(epc)
	if !c.supports(epc) {
		t.Fatalf("EPC dropped after 2 PDC=0")
	}
	// 3rd triggers the drop.
	c.recordPDCZero(epc)
	if c.supports(epc) {
		t.Fatalf("EPC NOT dropped after 3 PDC=0")
	}
}

func TestPDCOkResetsStreak(t *testing.T) {
	c := newBareCollector(5, 3)
	const epc byte = 0xE8

	c.recordPDCZero(epc)
	c.recordPDCZero(epc) // streak = 2
	c.recordPDCOk(epc)   // reset
	c.recordPDCZero(epc) // streak = 1 again
	c.recordPDCZero(epc) // 2
	if !c.supports(epc) {
		t.Fatalf("EPC dropped despite PDC-ok reset breaking the streak")
	}
	c.recordPDCZero(epc) // 3 — now drop
	if c.supports(epc) {
		t.Fatalf("EPC NOT dropped after reset + 3 subsequent PDC=0")
	}
}

func TestPDCZeroAfterDropIsIdempotent(t *testing.T) {
	c := newBareCollector(5, 2)
	const epc byte = 0x9F

	c.recordPDCZero(epc)
	c.recordPDCZero(epc) // dropped
	// Further calls should neither panic nor undo the drop.
	c.recordPDCZero(epc)
	c.recordPDCZero(epc)
	if c.supports(epc) {
		t.Fatalf("EPC un-dropped by extra PDC=0 calls")
	}
}

func TestSkipIfDisconnected(t *testing.T) {
	c := newBareCollector(5, 3)
	// Nil hook → never skips.
	if c.skipIfDisconnected("x") {
		t.Fatalf("skipped with nil IsConnected hook")
	}
	c.IsConnected = func() bool { return true }
	if c.skipIfDisconnected("x") {
		t.Fatalf("skipped despite IsConnected=true")
	}
	c.IsConnected = func() bool { return false }
	if !c.skipIfDisconnected("x") {
		t.Fatalf("did not skip despite IsConnected=false")
	}
}
