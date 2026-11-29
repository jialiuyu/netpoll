// Copyright 2026 CloudWeGo Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package rdma

import (
	"context"
	"runtime"
	"testing"
	"time"
)

func TestConfigDefaults(t *testing.T) {
	dev := &Device{NumCompVectors: 4, MaxCQE: 50000, MaxInlineData: 512}
	for _, input := range []Config{{}, DefaultConfig()} {
		cfg, err := input.Resolve(dev)
		if err != nil {
			t.Fatal(err)
		}
		k := runtime.GOMAXPROCS(0) / 4
		if k < 1 {
			k = 1
		}
		if k > 4 {
			k = 4
		}
		if cfg.PollerNum != k || cfg.PortNum != 1 || cfg.GIDIndex != -1 ||
			cfg.PollBatchSize != 64 || cfg.MaxDrainBudget != 512 || cfg.AckBatchThresh != 64 ||
			cfg.SQDepth != 256 || cfg.RQDepth != 64 || cfg.CQDepth != 32768 || cfg.RecvSlotSize != 4096 ||
			cfg.SlabSize != 32<<20 || cfg.MaxPinnedMemory != 4<<30 || cfg.StaticRingSize != 2<<20 ||
			cfg.DataMode != DataModeHybrid || cfg.WriteTargetMode != WriteTargetLease || cfg.LargeWriteThreshold != 16<<10 ||
			cfg.WriteSegmentSize != 64<<10 || cfg.MaxInlineData != 256 || cfg.SendSignalInterval != 16 ||
			cfg.RecvRefillBatch != 16 || cfg.HandshakeTimeout != 3*time.Second || cfg.LeaseTimeout != 3*time.Second ||
			cfg.EnableTCPFallback || cfg.PinPollerThread || cfg.SpinBudget != 0 || cfg.MaxInflightBytesPerPoller != 0 ||
			cfg.Runner == nil {
			t.Fatalf("unexpected defaults: %+v", cfg)
		}
	}
}

func TestConfigOverridesAndDeviceLimits(t *testing.T) {
	dev := &Device{NumCompVectors: 1, MaxCQE: 1024, MaxInlineData: 64}
	input := DefaultConfig()
	input.WriteTargetMode, input.DataMode = WriteTargetStaticRing, DataModeWriteImmOnly
	input.GIDIndex, input.WriteSegmentSize = 0, 0
	ran := false
	input.Runner = func(_ context.Context, f func()) { f() }
	cfg, err := input.Resolve(dev)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Runner(context.Background(), func() { ran = true })
	if !ran || cfg.CQDepth != 1024 || cfg.MaxInlineData != 64 || cfg.PollerNum != 1 ||
		cfg.GIDIndex != 0 || cfg.WriteSegmentSize != 0 || cfg.LargeWriteThreshold != 4096 {
		t.Fatalf("unexpected resolved config: %+v", cfg)
	}
	input.MaxInlineData, input.LargeWriteThreshold = 0, 512
	cfg, err = input.Resolve(dev)
	if err != nil || cfg.MaxInlineData != 0 || cfg.LargeWriteThreshold != 512 {
		t.Fatal(cfg, err)
	}
}

func TestConfigInvalid(t *testing.T) {
	dev := &Device{NumCompVectors: 2, MaxCQE: 100, MaxInlineData: 0}
	for _, change := range []func(*Config){
		func(c *Config) { c.PollerNum = -1 }, func(c *Config) { c.RQDepth = 9 },
		func(c *Config) { c.SlabSize = 4096 }, func(c *Config) { c.MaxPinnedMemory = 1 },
		func(c *Config) { c.MaxPinnedMemory = 16<<30 + 1 }, func(c *Config) { c.RecvRefillBatch = 65 },
		func(c *Config) { c.RQDepth = 16; c.RecvRefillBatch = 8 },
		func(c *Config) { c.RecvSlotSize = 8192 }, func(c *Config) { c.GIDIndex = -2 },
		func(c *Config) { c.WriteSegmentSize = -1 }, func(c *Config) { c.SpinBudget = -1 },
		func(c *Config) { c.DataMode = 3 }, func(c *Config) { c.WriteTargetMode = 2 },
		func(c *Config) { c.WriteTargetMode = WriteTargetStaticRing; c.StaticRingSize = 3 << 20 },
	} {
		cfg := DefaultConfig()
		change(&cfg)
		if _, err := cfg.Resolve(dev); err == nil {
			t.Fatalf("accepted %+v", cfg)
		}
	}
	if _, err := (Config{}).Resolve(nil); err == nil {
		t.Fatal("accepted nil device")
	}
}

func TestConfigPollerAndBatchLimits(t *testing.T) {
	dev := &Device{NumCompVectors: 1, MaxCQE: 1024}
	for _, n := range []int{0, 1, 64} {
		cfg, err := (Config{PollerNum: 3, PollBatchSize: n}).Resolve(dev)
		wantBatch := n
		if n == 0 {
			wantBatch = 64
		}
		if err != nil || cfg.PollerNum != 3 || cfg.PollBatchSize != wantBatch {
			t.Fatalf("explicit pollers, batch %d: got pollers=%d batch=%d err=%v", n, cfg.PollerNum, cfg.PollBatchSize, err)
		}
	}
	for _, n := range []int{-1, 65} {
		if _, err := (Config{PollBatchSize: n}).Resolve(dev); err == nil {
			t.Fatalf("accepted poll batch %d", n)
		}
	}
}

func TestConfigMRGeometry(t *testing.T) {
	dev := &Device{NumCompVectors: 1, MaxCQE: 1024}
	for _, tc := range []struct {
		name   string
		slab   int
		budget int64
		ring   int
		valid  bool
	}{
		{"above old budget", 32 << 20, 8 << 30, 64 << 10, true},
		{"last slab index", 32 << 20, 16 << 30, 4 << 20, true},
		{"beyond last slab", 32 << 20, 16<<30 + 1, 2 << 20, false},
		{"small slab limit", 1 << 20, 512 << 20, 128 << 10, true},
		{"unaddressable small slabs", 1 << 20, 512<<20 + 1, 128 << 10, false},
		{"ring below minimum", 1 << 20, 1 << 20, 32 << 10, false},
		{"ring above maximum", 8 << 20, 8 << 20, 8 << 20, false},
		{"non-power-of-two divisor", 3 << 20, 3 << 20, 192 << 10, false},
		{"ring does not divide slab", 3 << 20, 3 << 20, 2 << 20, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{SlabSize: tc.slab, MaxPinnedMemory: tc.budget, WriteTargetMode: WriteTargetStaticRing, StaticRingSize: tc.ring}
			got, err := cfg.Resolve(dev)
			if (err == nil) != tc.valid || (tc.valid && (got.MaxPinnedMemory != tc.budget || got.StaticRingSize != tc.ring)) {
				t.Fatalf("budget=%d ring=%d err=%v", got.MaxPinnedMemory, got.StaticRingSize, err)
			}
		})
	}
	// With 4 KiB slots a 4 GiB slab uses all 20 block-index bits.
	var largest int64 = 4 << 30
	if int64(int(largest)) == largest {
		cfg := Config{SlabSize: int(largest), MaxPinnedMemory: 512 * largest}
		if _, err := cfg.Resolve(dev); err != nil {
			t.Fatal(err)
		}
		cfg.SlabSize += 1 << 20
		if _, err := cfg.Resolve(dev); err == nil {
			t.Fatal("accepted more than 20 bits of block indices")
		}
	}
}
