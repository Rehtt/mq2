package broker

import (
	"sync"
	"testing"
)

func TestMemoryBudgetTryAcquire(t *testing.T) {
	mb := NewMemoryBudget(100)

	if !mb.TryAcquire(50) {
		t.Error("50/100 应该能申请到")
	}
	if mb.Used() != 50 {
		t.Errorf("used: got %d, want 50", mb.Used())
	}

	if !mb.TryAcquire(50) {
		t.Error("100/100 应该能申请到")
	}

	if mb.TryAcquire(1) {
		t.Error("101/100 不应该能申请到")
	}
}

func TestMemoryBudgetForceAcquire(t *testing.T) {
	mb := NewMemoryBudget(100)
	mb.ForceAcquire(200)
	if mb.Used() != 200 {
		t.Errorf("ForceAcquire 后 used 应该是 200, 实际 %d", mb.Used())
	}
}

func TestMemoryBudgetRelease(t *testing.T) {
	mb := NewMemoryBudget(100)
	mb.ForceAcquire(80)
	mb.Release(30)
	if mb.Used() != 50 {
		t.Errorf("释放 30 后 used 应该是 50, 实际 %d", mb.Used())
	}
}

func TestMemoryBudgetReleaseClampZero(t *testing.T) {
	mb := NewMemoryBudget(100)
	mb.ForceAcquire(10)
	mb.Release(100)
	if mb.Used() != 0 {
		t.Errorf("过量释放后 used 应该钳制到 0, 实际 %d", mb.Used())
	}
}

func TestMemoryBudgetLimit(t *testing.T) {
	mb := NewMemoryBudget(1024)
	if mb.Limit() != 1024 {
		t.Errorf("limit: got %d, want 1024", mb.Limit())
	}
}

func TestMemoryBudgetConcurrency(t *testing.T) {
	mb := NewMemoryBudget(1000000)
	const goroutines = 100
	const ops = 1000

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < ops; i++ {
				mb.TryAcquire(1)
				mb.Release(1)
			}
		}()
	}
	wg.Wait()

	used := mb.Used()
	if used != 0 {
		t.Errorf("并发申请释放后 used 应该为 0, 实际 %d", used)
	}
}

func TestFormatBytes(t *testing.T) {
	tests := []struct {
		input int64
		want  string
	}{
		{0, "0B"},
		{512, "512B"},
		{1024, "1.0KB"},
		{1536, "1.5KB"},
		{1048576, "1.0MB"},
		{1073741824, "1.0GB"},
		{1610612736, "1.5GB"},
	}
	for _, tc := range tests {
		got := FormatBytes(tc.input)
		if got != tc.want {
			t.Errorf("FormatBytes(%d) = %q, want %q", tc.input, got, tc.want)
		}
	}
}
