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

import "sync/atomic"

// StatsSnapshot holds the per-manager counters and current resource gauges.
// Each field is sampled independently.
type StatsSnapshot struct {
	PollCQCalls    uint64
	PollCQEmpty    uint64
	CQEsRecv       uint64
	CQEsWriteImm   uint64
	CQEsSend       uint64
	CQEsFlushErr   uint64
	CQEsError      uint64
	CompEvents     uint64
	ReqNotifyCalls uint64
	SpinHits       uint64
	BudgetHitCount uint64
	BatchWakeups   uint64
	MergedWakeups  uint64

	SendPackets       uint64
	SendInlinePackets uint64
	SendBytes         uint64
	WriteChains       uint64
	WriteWRsTotal     uint64
	WriteBytes        uint64
	LeaseRequests     uint64
	LeaseGrants       uint64
	LeaseDegraded     uint64
	LeaseQueued       uint64
	CtrlCreditsSent   uint64
	CtrlCreditsRecv   uint64
	SendCreditWaits   uint64
	RingCreditWaits   uint64
	SendWindowWaits   uint64
	ReaderSpillCount  uint64
	RNRErrors         uint64

	SlabsAllocated        uint64
	PinnedBytes           uint64
	RXSlotsInUse          uint64
	TXSlotsInUse          uint64
	LeaseBlocksInUse      uint64
	StaticRingsInUse      uint64
	ActiveConns           uint64
	HandshakesOK          uint64
	HandshakesFallbackTCP uint64
	HandshakesFailed      uint64
	AsyncErrors           uint64
}

type stats struct {
	PollCQCalls    atomic.Uint64
	PollCQEmpty    atomic.Uint64
	CQEsRecv       atomic.Uint64
	CQEsWriteImm   atomic.Uint64
	CQEsSend       atomic.Uint64
	CQEsFlushErr   atomic.Uint64
	CQEsError      atomic.Uint64
	CompEvents     atomic.Uint64
	ReqNotifyCalls atomic.Uint64
	SpinHits       atomic.Uint64
	BudgetHitCount atomic.Uint64
	BatchWakeups   atomic.Uint64
	MergedWakeups  atomic.Uint64

	SendPackets       atomic.Uint64
	SendInlinePackets atomic.Uint64
	SendBytes         atomic.Uint64
	WriteChains       atomic.Uint64
	WriteWRsTotal     atomic.Uint64
	WriteBytes        atomic.Uint64
	LeaseRequests     atomic.Uint64
	LeaseGrants       atomic.Uint64
	LeaseDegraded     atomic.Uint64
	LeaseQueued       atomic.Uint64
	CtrlCreditsSent   atomic.Uint64
	CtrlCreditsRecv   atomic.Uint64
	SendCreditWaits   atomic.Uint64
	RingCreditWaits   atomic.Uint64
	SendWindowWaits   atomic.Uint64
	ReaderSpillCount  atomic.Uint64
	RNRErrors         atomic.Uint64

	SlabsAllocated        atomic.Uint64
	PinnedBytes           atomic.Uint64
	RXSlotsInUse          atomic.Uint64
	TXSlotsInUse          atomic.Uint64
	LeaseBlocksInUse      atomic.Uint64
	StaticRingsInUse      atomic.Uint64
	ActiveConns           atomic.Uint64
	HandshakesOK          atomic.Uint64
	HandshakesFallbackTCP atomic.Uint64
	HandshakesFailed      atomic.Uint64
	AsyncErrors           atomic.Uint64
}

func (s *stats) snapshot() StatsSnapshot {
	return StatsSnapshot{
		PollCQCalls:    s.PollCQCalls.Load(),
		PollCQEmpty:    s.PollCQEmpty.Load(),
		CQEsRecv:       s.CQEsRecv.Load(),
		CQEsWriteImm:   s.CQEsWriteImm.Load(),
		CQEsSend:       s.CQEsSend.Load(),
		CQEsFlushErr:   s.CQEsFlushErr.Load(),
		CQEsError:      s.CQEsError.Load(),
		CompEvents:     s.CompEvents.Load(),
		ReqNotifyCalls: s.ReqNotifyCalls.Load(),
		SpinHits:       s.SpinHits.Load(),
		BudgetHitCount: s.BudgetHitCount.Load(),
		BatchWakeups:   s.BatchWakeups.Load(),
		MergedWakeups:  s.MergedWakeups.Load(),

		SendPackets:       s.SendPackets.Load(),
		SendInlinePackets: s.SendInlinePackets.Load(),
		SendBytes:         s.SendBytes.Load(),
		WriteChains:       s.WriteChains.Load(),
		WriteWRsTotal:     s.WriteWRsTotal.Load(),
		WriteBytes:        s.WriteBytes.Load(),
		LeaseRequests:     s.LeaseRequests.Load(),
		LeaseGrants:       s.LeaseGrants.Load(),
		LeaseDegraded:     s.LeaseDegraded.Load(),
		LeaseQueued:       s.LeaseQueued.Load(),
		CtrlCreditsSent:   s.CtrlCreditsSent.Load(),
		CtrlCreditsRecv:   s.CtrlCreditsRecv.Load(),
		SendCreditWaits:   s.SendCreditWaits.Load(),
		RingCreditWaits:   s.RingCreditWaits.Load(),
		SendWindowWaits:   s.SendWindowWaits.Load(),
		ReaderSpillCount:  s.ReaderSpillCount.Load(),
		RNRErrors:         s.RNRErrors.Load(),

		SlabsAllocated:        s.SlabsAllocated.Load(),
		PinnedBytes:           s.PinnedBytes.Load(),
		RXSlotsInUse:          s.RXSlotsInUse.Load(),
		TXSlotsInUse:          s.TXSlotsInUse.Load(),
		LeaseBlocksInUse:      s.LeaseBlocksInUse.Load(),
		StaticRingsInUse:      s.StaticRingsInUse.Load(),
		ActiveConns:           s.ActiveConns.Load(),
		HandshakesOK:          s.HandshakesOK.Load(),
		HandshakesFallbackTCP: s.HandshakesFallbackTCP.Load(),
		HandshakesFailed:      s.HandshakesFailed.Load(),
		AsyncErrors:           s.AsyncErrors.Load(),
	}
}
