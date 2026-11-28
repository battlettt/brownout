package brownout

import (
	"os"
	"strconv"
	"testing"
)

func TestPowerLoss(t *testing.T) {
	iters := 150
	if testing.Short() {
		iters = 30
	}
	if s := os.Getenv("BROWNOUT_POWERLOSS_ITERS"); s != "" {
		iters, _ = strconv.Atoi(s)
	}
	seed := int64(1)
	if s := os.Getenv("BROWNOUT_SEED"); s != "" {
		seed, _ = strconv.ParseInt(s, 10, 64)
	}
	rep, err := RunPowerLoss(PowerLossConfig{
		Seed: seed, Iterations: iters, Workers: 4, Keys: 300,
		MaxOps: 3000, RecoveryCrashPercent: 15,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%+v", rep)
	if rep.AckedWrites == 0 || rep.Flushes == 0 || rep.Compactions == 0 {
		t.Fatalf("workload too small to mean anything: %+v", rep)
	}
}
