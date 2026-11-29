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

// Package rdma provides the building blocks of the RDMA transport for netpoll.
package rdma

import (
	"context"
	"fmt"
	"runtime"
	"time"

	"github.com/cloudwego/netpoll/internal/runner"
)

// DataMode selects which RDMA operations may carry application bytes.
type DataMode uint8

const (
	DataModeHybrid DataMode = iota
	DataModeSendOnly
	DataModeWriteImmOnly
)

// WriteTargetMode selects the remote destination for RDMA writes.
type WriteTargetMode uint8

const (
	WriteTargetLease WriteTargetMode = iota
	WriteTargetStaticRing
)

const (
	reservedCtrl           = 8
	reservedFin            = 1
	defaultMaxPinnedMemory = 4 << 30
	recvBlockSize          = 4 << 10
	maxSlabs               = 1 << 9
	maxBlocksPerSlab       = 1 << 20
)

// Config controls device selection, polling, memory, flow control and handshakes.
// Config{} uses the frozen defaults. Start from DefaultConfig to explicitly
// select GID index zero, disable inline sends or disable WRITE segmentation.
type Config struct {
	DeviceName      string
	PortNum         uint8
	GIDIndex        int
	PollerNum       int
	PinPollerThread bool
	Runner          func(context.Context, func())

	PollBatchSize  int
	MaxDrainBudget int
	AckBatchThresh int
	SpinBudget     time.Duration

	SQDepth         int
	RQDepth         int
	CQDepth         int
	RecvSlotSize    int
	SlabSize        int
	MaxPinnedMemory int64
	StaticRingSize  int

	DataMode                  DataMode
	WriteTargetMode           WriteTargetMode
	LargeWriteThreshold       int
	WriteSegmentSize          int
	MaxInlineData             int
	SendSignalInterval        int
	RecvRefillBatch           int
	MaxInflightBytesPerPoller int64

	HandshakeTimeout  time.Duration
	LeaseTimeout      time.Duration
	EnableTCPFallback bool
	Backend           VerbsBackend

	explicitZeros bool
}

// DefaultConfig returns editable defaults. PollerNum and LargeWriteThreshold
// stay automatic (zero) until Resolve knows the device and write target.
func DefaultConfig() Config { return (Config{}).withDefaults() }

func defaultIfZero[T comparable](v *T, fallback T) {
	var zero T
	if *v == zero {
		*v = fallback
	}
}

func (c Config) withDefaults() Config {
	if !c.explicitZeros {
		defaultIfZero(&c.GIDIndex, -1)
		defaultIfZero(&c.WriteSegmentSize, 64<<10)
		defaultIfZero(&c.MaxInlineData, 256)
		c.explicitZeros = true
	}
	defaultIfZero(&c.PortNum, 1)
	defaultIfZero(&c.PollBatchSize, 64)
	defaultIfZero(&c.MaxDrainBudget, 512)
	defaultIfZero(&c.AckBatchThresh, 64)
	defaultIfZero(&c.SQDepth, 256)
	defaultIfZero(&c.RQDepth, 64)
	defaultIfZero(&c.CQDepth, 32768)
	defaultIfZero(&c.RecvSlotSize, recvBlockSize)
	defaultIfZero(&c.SlabSize, 32<<20)
	defaultIfZero(&c.MaxPinnedMemory, defaultMaxPinnedMemory)
	defaultIfZero(&c.StaticRingSize, 2<<20)
	defaultIfZero(&c.SendSignalInterval, 16)
	defaultIfZero(&c.RecvRefillBatch, 16)
	defaultIfZero(&c.HandshakeTimeout, 3*time.Second)
	defaultIfZero(&c.LeaseTimeout, 3*time.Second)
	if c.Runner == nil {
		c.Runner = runner.RunTask
	}
	return c
}

// Resolve returns a validated copy for an opened device. A zero inline limit
// reported by the device disables inline sends.
func (c Config) Resolve(dev *Device) (Config, error) {
	if dev == nil || dev.NumCompVectors < 1 || dev.MaxCQE < 1 || dev.MaxInlineData < 0 {
		return Config{}, fmt.Errorf("rdma: invalid device capabilities")
	}
	c = c.withDefaults()
	if c.PollerNum == 0 {
		c.PollerNum = runtime.GOMAXPROCS(0) / 4
		if c.PollerNum < 1 {
			c.PollerNum = 1
		}
		if c.PollerNum > 8 {
			c.PollerNum = 8
		}
		if c.PollerNum > dev.NumCompVectors {
			c.PollerNum = dev.NumCompVectors
		}
	}
	if c.LargeWriteThreshold == 0 {
		c.LargeWriteThreshold = 16 << 10
		if c.WriteTargetMode == WriteTargetStaticRing {
			c.LargeWriteThreshold = 4 << 10
		}
	}
	if c.CQDepth > dev.MaxCQE {
		c.CQDepth = dev.MaxCQE
	}
	if c.MaxInlineData > dev.MaxInlineData {
		c.MaxInlineData = dev.MaxInlineData
	}

	switch {
	case c.GIDIndex < -1 || c.PollerNum < 1:
		return Config{}, fmt.Errorf("rdma: invalid GID index %d or poller count %d", c.GIDIndex, c.PollerNum)
	case c.PollBatchSize < 1 || c.PollBatchSize > 64 || c.MaxDrainBudget < 1 || c.AckBatchThresh < 1 || c.SpinBudget < 0:
		return Config{}, fmt.Errorf("rdma: invalid poll budget, batch or spin duration")
	case c.SQDepth < 1 || c.CQDepth < 1 || c.RQDepth <= reservedCtrl+reservedFin:
		return Config{}, fmt.Errorf("rdma: invalid queue depths SQ=%d, RQ=%d, CQ=%d", c.SQDepth, c.RQDepth, c.CQDepth)
	case c.RecvRefillBatch < 1 || c.RecvRefillBatch > 64 || c.RecvRefillBatch > c.RQDepth-reservedCtrl-reservedFin:
		// A unidirectional sender can exhaust its data credits before a bigger
		// batch is ready, leaving the receiver unable to replenish the window.
		return Config{}, fmt.Errorf("rdma: receive refill batch %d must fit in 64 WRs and %d data slots", c.RecvRefillBatch, c.RQDepth-reservedCtrl-reservedFin)
	case c.RecvSlotSize != recvBlockSize:
		return Config{}, fmt.Errorf("rdma: invalid receive slot size %d", c.RecvSlotSize)
	case c.DataMode > DataModeWriteImmOnly || c.WriteTargetMode > WriteTargetStaticRing:
		return Config{}, fmt.Errorf("rdma: unknown data mode %d or write target %d", c.DataMode, c.WriteTargetMode)
	case c.WriteSegmentSize < 0 || c.LargeWriteThreshold < 0 || c.MaxInlineData < 0 || c.SendSignalInterval < 1 || c.MaxInflightBytesPerPoller < 0:
		return Config{}, fmt.Errorf("rdma: invalid transfer size or signaling interval")
	case c.HandshakeTimeout < 0 || c.LeaseTimeout < 0:
		return Config{}, fmt.Errorf("rdma: negative handshake or lease timeout")
	}
	if err := c.validatePoolGeometry(); err != nil {
		return Config{}, err
	}
	return c, nil
}

func (c Config) validatePoolGeometry() error {
	// Bound the 20-bit slot index before computing the 9-bit slab capacity.
	if c.SlabSize <= 0 || c.SlabSize%(1<<20) != 0 || c.SlabSize/recvBlockSize > maxBlocksPerSlab {
		return fmt.Errorf("rdma: invalid MR slab size %d", c.SlabSize)
	}
	if c.MaxPinnedMemory < int64(c.SlabSize) || c.MaxPinnedMemory > maxSlabs*int64(c.SlabSize) {
		return fmt.Errorf("rdma: pinned memory budget %d incompatible with slab %d", c.MaxPinnedMemory, c.SlabSize)
	}
	if n := c.StaticRingSize; c.WriteTargetMode == WriteTargetStaticRing &&
		(n < 64<<10 || n > 4<<20 || n&(n-1) != 0 || c.SlabSize%n != 0) {
		return fmt.Errorf("rdma: static ring size %d incompatible with slab %d", n, c.SlabSize)
	}
	return nil
}
