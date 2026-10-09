package selftest_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/lab"
	"github.com/brenc/haproxy-table-aggregator/internal/lab/labtest"
	"github.com/brenc/haproxy-table-aggregator/internal/qualify/selftest"
)

func gate(t *testing.T) {
	t.Helper()
	if os.Getenv(selftest.EnvSelfTest) != "1" {
		t.Skipf("deliberately broken runner self-test; runs only with %s=1", selftest.EnvSelfTest)
	}
}

func TestSelftestPass(t *testing.T) {
	gate(t)
	labtest.Measure(t, labtest.Measurement{Name: "selftest_value", Value: 1, Unit: "ms", Bound: 10})
}

func TestSelftestBound(t *testing.T) {
	gate(t)
	labtest.Measure(t, labtest.Measurement{Name: "selftest_value", Value: 50, Unit: "ms", Bound: 10})
}

func TestSelftestSkip(t *testing.T) {
	gate(t)
	t.Run("inner", func(t *testing.T) { t.Skip("a skip inside a passing test") })
}

func TestSelftestFailWithLab(t *testing.T) {
	gate(t)
	l := labtest.Start(t, lab.Options{})
	c, err := lab.NewClient(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Send(context.Background(), l.Node("a").LabAddr, "2001:db8::1"); err != nil {
		t.Fatal(err)
	}
	t.Fatal("deliberate failure with a lab running; its cleanup must still stop it")
}

func TestSelftestLeak(t *testing.T) {
	gate(t)
	// Its own process group and no parent-death signal: only the
	// runner's leftover search can find it.
	cmd := exec.CommandContext(context.Background(), "sleep", "300")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(os.TempDir(), "selftest-leftover"), []byte("left behind\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestSelftestHang must stay last: its timeout ends the binary.
func TestSelftestHang(t *testing.T) {
	gate(t)
	labtest.Start(t, lab.Options{})
	time.Sleep(time.Hour)
}
