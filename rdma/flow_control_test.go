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

//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package rdma

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/cloudwego/netpoll"
)

func TestFlowCreditsReserveAndRefill(t *testing.T) {
	c := &RDMAConnection{cfg: DefaultConfig(), writeWake: make(chan struct{}, 1), peer: HelloFrame{InitialDataRQCredits: 55, ReservedCtrlCredits: 8, StaticRingSize: 2 << 20}}
	c.initFlow()
	if err := c.initPeerCredits(); err != nil {
		t.Fatal(err)
	}
	f := &c.flow
	f.data -= 7
	f.ctrl -= 3
	if err := c.applyCredits(immediate{Type: DATA_SEND, RQCredit: 5}); err != nil {
		t.Fatal(err)
	}
	if f.ctrl != 8 || f.data != 50 || f.fin != 1 {
		t.Fatalf("data=%d ctrl=%d fin=%d", f.data, f.ctrl, f.fin)
	}
	if err := c.applyCredits(immediate{Type: CTRL_CREDIT, RQCredit: 6}); err == nil {
		t.Fatal("accepted more RQ credits than consumed")
	}
	if f.data != 50 || f.ctrl != 8 {
		t.Fatal("invalid update partly applied")
	}
	if err := c.applyCredits(immediate{Type: CTRL_CREDIT, RingCreditBytes: 1}); err == nil {
		t.Fatal("accepted duplicate ring credit")
	}
}

func TestFlowNoControlCreditPingPong(t *testing.T) {
	c := &RDMAConnection{cfg: DefaultConfig()}
	c.initFlow()
	c.flow.pendingCtrl = 8
	if c.creditDue(false) {
		t.Fatal("control-only returns should ride next outgoing packet")
	}
	c.flow.pendingData = 14
	if !c.creditDue(false) {
		t.Fatal("data quarter-window did not request credit")
	}
	c.flow.pendingData = 0
	c.flow.pendingRing = 1
	if c.creditDue(false) || !c.creditDue(true) {
		t.Fatal("spill did not force byte credit")
	}
}

func TestFlowWindowSharedAcrossConnections(t *testing.T) {
	w := new(sendWindow)
	a := &RDMAConnection{writeWake: make(chan struct{}, 1)}
	b := &RDMAConnection{writeWake: make(chan struct{}, 1)}
	if !w.reserve(a, 60, 64) || w.reserve(b, 8, 64) {
		t.Fatal("window limit ignored")
	}
	w.release(60)
	select {
	case <-b.writeWake:
	default:
		t.Fatal("waiter on a different QP not signaled")
	}
	if !w.reserve(b, 8, 64) {
		t.Fatal("could not reuse returned bytes")
	}
	w.release(8)
	if n := w.used.Load(); n != 0 {
		t.Fatal(n)
	}
}

func TestManagerShutdownLimitLeavesCQHeadroom(t *testing.T) {
	b := NewFakeVerbs()
	cfg := managerConfig(b)
	cfg.RQDepth = 32
	cfg.SQDepth = 96
	cfg.CQDepth = 512
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	}()
	if got := cap(m.pollers[0].flushTokens); got != 2 {
		t.Fatalf("flush groups %d, want floor(512/(2*(96+32)))", got)
	}
}

// flowRecorder accepts a controllable prefix without delivering concurrent
// completions, so each assertion observes one exact point in the WR lifecycle.
type flowRecorder struct {
	*FakeVerbs
	sendLimit, recvLimit int
	sent                 []SendWRDesc
}

func (b *flowRecorder) PostSendChain(_ *QP, wrs []SendWRDesc) (int, error) {
	n := len(wrs)
	if n > b.sendLimit && b.sendLimit >= 0 {
		b.sent = append(b.sent, wrs[:b.sendLimit]...)
		return b.sendLimit, syscall.ENOMEM
	}
	b.sent = append(b.sent, wrs...)
	return n, nil
}

func (b *flowRecorder) PostRecvBatch(_ *QP, wrs []RecvWRDesc) (int, error) {
	if len(wrs) > b.recvLimit && b.recvLimit >= 0 {
		return b.recvLimit, syscall.ENOMEM
	}
	return len(wrs), nil
}

func flowTestConn(t *testing.T, window int64) (*RDMAConnection, *flowRecorder) {
	t.Helper()
	b := &flowRecorder{FakeVerbs: NewFakeVerbs(), sendLimit: -1, recvLimit: -1}
	cfg := managerConfig(b)
	cfg.MaxInflightBytesPerPoller = window
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	c := &RDMAConnection{
		manager: m, pool: m.pool, cfg: m.cfg, writeWake: make(chan struct{}, 1), closing: make(chan struct{}),
		transport: &managedQP{poller: m.pollers[0]}, peer: HelloFrame{InitialDataRQCredits: 55, ReservedCtrlCredits: 8, StaticRingSize: 2 << 20},
	}
	c.initFlow()
	if err := c.initPeerCredits(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c.destroyFlow()
		if err := m.Close(); err != nil {
			t.Error(err)
		}
		if s := m.Stats(); s.TXSlotsInUse|s.RXSlotsInUse|s.PinnedBytes != 0 {
			t.Fatal(s)
		}
	})
	return c, b
}

func TestFlowCloseFencesUnsignaledTail(t *testing.T) {
	for _, name := range []string{"accepted", "refused", "peer-FIN", "OOB-failure", "faulted-slot"} {
		t.Run(name, func(t *testing.T) {
			c, b := flowTestConn(t, 0)
			h, err := c.allocTX(17, time.Now().Add(time.Second))
			if err != nil {
				t.Fatal(err)
			}
			v, _ := c.pool.lookup(h.ID)
			w := []SendWRDesc{{Opcode: WRSendWithImm, Local: SGE{Addr: v.Addr, LKey: v.LKey, Length: 17}}}
			n, err := c.tryPost(w, []mrBlock{h}, immediate{Type: DATA_SEND}, 17, false)
			c.pool.release(h)
			if n != 1 || err != nil || b.sent[0].Signaled {
				t.Fatal(n, err, b.sent)
			}
			data, ctrl, fin, ring := c.flow.data, c.flow.ctrl, c.flow.fin, c.flow.ring
			switch name {
			case "refused":
				b.sendLimit = 0
			case "peer-FIN":
				c.finSeen.Store(true)
			case "OOB-failure":
				c.recordFailure(errors.New("OOB disconnected"))
			}
			c.stopPosting(name == "faulted-slot")
			c.stopPosting(name == "faulted-slot")
			if _, err := c.tryPost(w, nil, immediate{Type: DATA_SEND}, 17, false); !errors.Is(err, netpoll.ErrConnClosed) {
				t.Fatal("application post after shutdown", err)
			}
			if c.manager.Stats().TXSlotsInUse != 1 || c.flow.data != data || c.flow.ctrl != ctrl || c.flow.fin != fin || c.flow.ring != ring {
				t.Fatal("early release or a debit for the empty WRITE")
			}
			if name == "accepted" {
				if c.flowDrained() || len(b.sent) != 2 {
					t.Fatal("destroy allowed before fence completion", b.sent)
				}
				marker := b.sent[1]
				send, _, _, seq := decodeWRID(marker.WRID)
				if !send || seq != 2 || !marker.Signaled || marker.Opcode != WRWrite || wrLength(marker) != 0 {
					t.Fatal(marker)
				}
				if err := c.finishSend(seq); err != nil {
					t.Fatal(err)
				}
				if !c.flowDrained() || c.manager.Stats().TXSlotsInUse != 0 {
					t.Fatal("fence did not retire the unsignaled prefix")
				}
			} else {
				if len(b.sent) != 1 || !c.flowDrained() || !c.flowHasTail() {
					t.Fatal("uncovered tail must wait for DestroyQP without a peer probe", b.sent)
				}
				c.destroyFlow()
				if c.manager.Stats().TXSlotsInUse != 0 {
					t.Fatal("remaining tail survived DestroyQP")
				}
			}
		})
	}
}

func TestFlowPartialWriteDebitsAcceptedPrefix(t *testing.T) {
	c, b := flowTestConn(t, 128)
	b.sendLimit = 2
	var blocks [3]mrBlock
	var wr [3]SendWRDesc
	for i := range blocks {
		h, err := c.allocTX(10, time.Now().Add(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		v, _ := c.pool.lookup(h.ID)
		blocks[i] = h
		wr[i] = SendWRDesc{Opcode: WRWrite, Local: SGE{Addr: v.Addr, LKey: v.LKey, Length: uint32(i + 1)}}
	}
	wr[2].Opcode = WRWriteWithImm
	f := &c.flow
	f.pendingData, f.pendingCtrl = 10, 1
	n, err := c.tryPost(wr[:], blocks[:], immediate{Type: DATA_WRITE_RING, TotalWaveWriteBytes: 6}, 6, true)
	for _, h := range blocks {
		c.pool.release(h)
	}
	if n != 2 || !errors.Is(err, syscall.ENOMEM) || f.next != 2 || f.data != f.dataMax || f.ring != f.ringMax-3 || f.pendingData != 10 || f.pendingCtrl != 1 {
		t.Fatalf("n=%d err=%v next=%d data=%d ring=%d pending=%d/%d", n, err, f.next, f.data, f.ring, f.pendingData, f.pendingCtrl)
	}
	if c.transport.poller.window.used.Load() != 3 || c.manager.Stats().TXSlotsInUse != 2 || b.sent[0].Signaled || b.sent[1].Signaled {
		t.Fatal("unaccepted WR left resources reserved")
	}
	c.destroyFlow()
	if c.transport.poller.window.used.Load() != 0 || c.manager.Stats().TXSlotsInUse != 0 {
		t.Fatal("prefix not freed")
	}
}

func TestFlowPartialReceivePublishesOnlyPostedSlots(t *testing.T) {
	c, b := flowTestConn(t, 0)
	b.recvLimit = 2
	c.cfg.RecvRefillBatch = 3
	var slots [3]mrBlock
	for i := range slots {
		h, err := c.allocBlock(recvBlockSize, useRX, time.Now().Add(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		slots[i] = h
		err = c.recycleRecv(h, DATA_SEND)
		if i < 2 && err != nil || i == 2 && !errors.Is(err, syscall.ENOMEM) {
			t.Fatalf("recv %d: %v", i, err)
		}
	}
	f := &c.flow
	if len(f.rxPosted) != 2 || len(f.refill) != 0 || f.pendingData != 2 || c.manager.Stats().RXSlotsInUse != 2 {
		t.Fatal("advertised an unposted receive")
	}
	h, err := c.takeRecv(slots[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	b.recvLimit = 1
	if err := c.recycleRecvDeferred(h, DATA_WRITE_RING); err != nil {
		t.Fatal(err)
	}
	if f.pendingData != 2 || len(f.rxPosted) != 2 {
		t.Fatal("return was not deferred")
	}
	c.returnDataCredit(1)
	if f.pendingData != 3 {
		t.Fatal("reader failed to restore deferred credit")
	}
}

func TestFlowRetryCreditAfterSQCompletion(t *testing.T) {
	c, b := flowTestConn(t, 0)
	c.flow.tx = make([]inflightSend, 1)
	w := []SendWRDesc{{Opcode: WRSendWithImm}}
	if _, err := c.tryPost(w, nil, immediate{Type: DATA_SEND}, 0, false); err != nil {
		t.Fatal(err)
	}
	c.flow.pendingData = 14
	c.flow.pendingCtrl = 2
	if err := c.flushCredits(); err != nil || len(b.sent) != 1 {
		t.Fatal(err, b.sent)
	}
	if err := c.finishSend(1); err != nil {
		t.Fatal(err)
	}
	if len(b.sent) != 2 {
		t.Fatal("still blocked after SQ freed")
	}
	msg, err := decodeImmediate(b.sent[1].ImmData)
	if err != nil || msg.Type != CTRL_CREDIT || msg.RQCredit != 16 || c.flow.pendingData+c.flow.pendingCtrl != 0 {
		t.Fatal(msg, err)
	}
	if err := c.finishSend(2); err != nil {
		t.Fatal(err)
	}
	if len(b.sent) != 2 {
		t.Fatal("credit-only ping-pong")
	}
}

func TestFlowSelectiveSequenceWrap(t *testing.T) {
	c, b := flowTestConn(t, 0)
	c.flow.retired = 1<<32 - 3
	c.flow.next = c.flow.retired
	w := []SendWRDesc{{Opcode: WRSendWithImm}, {Opcode: WRSendWithImm}, {Opcode: WRSendWithImm}, {Opcode: WRSendWithImm}}
	if n, err := c.tryPost(w, nil, immediate{Type: DATA_SEND}, 0, false); n != 4 || err != nil {
		t.Fatal(n, err)
	}
	if b.sent[0].Signaled || b.sent[1].Signaled || !b.sent[2].Signaled || b.sent[3].Signaled {
		t.Fatal(b.sent)
	}
	if err := c.finishSend(0); err != nil || c.flow.next-c.flow.retired != 1 {
		t.Fatal(err, c.flow.next, c.flow.retired)
	}
	if err := c.finishSend(0); err == nil {
		t.Fatal("duplicate completion accepted")
	}
}

func TestFlowCreditReceiveCannotInitiateCreditOrFlushPartialData(t *testing.T) {
	c, b := flowTestConn(t, 0)
	f := &c.flow
	f.ctrl--
	f.pendingData = 14 // Independently accrued debt, not yet submitted.
	h, err := c.allocBlock(recvBlockSize, useRX, time.Now().Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.recycleRecv(h, DATA_SEND); err != nil {
		t.Fatal(err)
	}
	h, err = c.allocBlock(recvBlockSize, useRX, time.Now().Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.recycleCreditRecv(h, immediate{Type: CTRL_CREDIT, RQCredit: 1}); err != nil {
		t.Fatal(err)
	}
	if len(b.sent) != 0 || len(f.refill) != 1 || f.pendingCtrl != 1 || f.pendingData != 14 {
		t.Fatal("credit repost initiated a send or flushed an unrelated batch")
	}
}

func TestFlowCreditReceiveRestartsPreviouslyBlockedDebt(t *testing.T) {
	c, b := flowTestConn(t, 0)
	// This test drives owner dispatch and the subsequent retry pass separately.
	p := &managedPoller{rdmaPoller: new(rdmaPoller)}
	p.table.init(&stats{}, nil)
	q := &QP{Number: 2}
	k, err := p.table.register(q, pollerHandler{})
	if err != nil {
		t.Fatal(err)
	}
	c.transport = &managedQP{poller: p, key: k, qp: q}
	f := &c.flow
	f.ctrl = 0
	f.pendingData = 14
	if err := c.flushCredits(); err != nil {
		t.Fatal(err)
	}
	h, err := c.allocBlock(recvBlockSize, useRX, time.Now().Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.recycleCreditRecv(h, immediate{Type: CTRL_CREDIT, RQCredit: 1}); err != nil {
		t.Fatal(err)
	}
	if len(b.sent) != 0 {
		t.Fatal("posted inside receive dispatch")
	}
	p.table.retryPending()
	if len(b.sent) != 1 || f.pendingData != 0 || f.pendingCtrl != 0 {
		t.Fatal("resumed send missed freshly reposted control slot")
	}
	p.table.retryPending()
	if len(b.sent) != 1 {
		t.Fatal("duplicate credit retry")
	}
}

func TestFlowDuplexAtQuarterWindow(t *testing.T) {
	for _, sizes := range [][2]int{{1, 1}, {2, 2}, {4, 4}, {8, 8}, {1, 8}, {8, 1}, {1, 2}, {2, 1}, {2, 4}, {4, 2}, {2, 8}, {8, 2}, {4, 8}, {8, 4}, {5, 8}, {8, 5}, {6, 8}, {8, 6}} {
		t.Run(fmt.Sprintf("%d-%d", sizes[0], sizes[1]), func(t *testing.T) {
			packets, batch := 256, 1
			if sizes == [2]int{8, 8} {
				packets, batch = 10000, 2
			}
			testFlowDuplexSend(t, sizes[0], sizes[1], batch, packets, packets)
		})
	}
}

// A sends into a five-slot window whose peer batches two returns. Delay
// A's outbound WRs while it consumes reverse traffic and earns four control
// packets. Returning only the control debt must not strand its next SEND.
func TestFlowFiveSlotWindowKeepsDataCredit(t *testing.T) {
	for _, remaining := range []int{0, 1} {
		t.Run(strconv.Itoa(remaining), func(t *testing.T) {
			fake := NewFakeVerbs()
			cfg := Config{Backend: fake, DataMode: DataModeSendOnly, RQDepth: reservedCtrl + reservedFin + 8, RecvRefillBatch: 1}
			a, b := connectTestPair(t, cfg, reservedCtrl+reservedFin+5)
			for _, c := range []*RDMAConnection{a, b} {
				c.SetReadTimeout(time.Second)
				c.SetWriteTimeout(time.Second)
			}
			send := func(c *RDMAConnection, count int) {
				t.Helper()
				for i := 0; i < count; i++ {
					if _, err := c.Write([]byte{1}); err != nil {
						t.Fatal(err)
					}
				}
			}
			send(a, 5-remaining)
			if err := fake.SetCompletionDelay(a.transport.qp, true); err != nil {
				t.Fatal(err)
			}
			send(b, 8)
			awaitTransport(t, "reverse data", func() bool { return a.Reader().Len() == 8 })
			if err := a.Reader().Skip(8); err != nil {
				t.Fatal(err)
			}
			send(a, remaining)
			if err := b.Reader().Skip(5 - remaining); err != nil {
				t.Fatal(err)
			}
			awaitTransport(t, "two reverse credit updates", func() bool { return a.manager.Stats().CtrlCreditsRecv >= 2 })
			if err := fake.SetCompletionDelay(a.transport.qp, false); err != nil {
				t.Fatal(err)
			}
			if err := b.Reader().Skip(remaining); err != nil {
				t.Fatal(err)
			}
			send(a, 1)
			if v, err := b.Reader().ReadByte(); err != nil || v != 1 || fake.RNRCount() != 0 {
				t.Fatal(v, err, fake.RNRCount())
			}
		})
	}
}

func TestFlowDuplexBecomesOneWay(t *testing.T) {
	for _, dims := range [][2]int{{1, 1}, {1, 8}, {8, 1}} {
		for _, counts := range [][2]int{{11, 512}, {512, 11}} {
			t.Run(fmt.Sprintf("%d-%d_%d-%d", dims[0], dims[1], counts[0], counts[1]), func(t *testing.T) {
				testFlowDuplexSend(t, dims[0], dims[1], 1, counts[0], counts[1])
			})
		}
	}
}

func testFlowDuplexSend(t *testing.T, left, right, batch, leftPackets, rightPackets int) {
	cfg := Config{DataMode: DataModeSendOnly, RQDepth: reservedCtrl + reservedFin + left, RecvRefillBatch: batch}
	a, b := connectTestPair(t, cfg, reservedCtrl+reservedFin+right)
	done := make(chan error, 4)
	for i, c := range []*RDMAConnection{a, b} {
		send, recv := leftPackets, rightPackets
		if i == 1 {
			send, recv = recv, send
		}
		c.SetReadTimeout(3 * time.Second)
		c.SetWriteTimeout(3 * time.Second)
		go func(c *RDMAConnection, packets int) {
			for i := 0; i < packets; i++ {
				if _, err := c.Write([]byte{byte(i)}); err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}(c, send)
		go func(c *RDMAConnection, packets int) {
			for i := 0; i < packets; i++ {
				p, err := c.Reader().Next(1)
				if err != nil {
					done <- err
					return
				}
				if p[0] != byte(i) {
					done <- errors.New("duplex bytes out of order")
					return
				}
				if err = c.Reader().Release(); err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}(c, recv)
	}
	for i := 0; i < 4; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if a.manager.backend.(*FakeVerbs).RNRCount() != 0 {
		t.Fatal("duplex exhausted RQ")
	}
	awaitTransport(t, "all credit packets delivered", func() bool {
		x, y := a.manager.Stats(), b.manager.Stats()
		return x.CtrlCreditsSent == y.CtrlCreditsRecv && y.CtrlCreditsSent == x.CtrlCreditsRecv
	})
	initial := a.manager.stats.CtrlCreditsSent.Load() + b.manager.stats.CtrlCreditsSent.Load()
	// Two owner round trips on each CQ give both peers the opportunity to
	// process the final credit packet; neither may initiate a reply to it.
	for i := 0; i < 2; i++ {
		for _, c := range []*RDMAConnection{a, b} {
			if err := c.transport.poller.call(func() error { return nil }); err != nil {
				t.Fatal(err)
			}
		}
	}
	if after := a.manager.stats.CtrlCreditsSent.Load() + b.manager.stats.CtrlCreditsSent.Load(); after != initial {
		t.Fatalf("idle credit traffic continued: %d -> %d", initial, after)
	}
}

func TestFlowContendedFINDoesNotWaitForSQ(t *testing.T) {
	c, b := flowTestConn(t, 0)
	c.closeBy.Store(1)
	c.flow.sqMu.Lock()
	done := make(chan (<-chan struct{}), 1)
	go func() { done <- c.tryPostFIN() }()
	select {
	case wait := <-done:
		c.flow.sqMu.Unlock()
		if wait != nil || len(b.sent) != 0 {
			t.Fatal("contended FIN was posted")
		}
	case <-time.After(100 * time.Millisecond):
		c.flow.sqMu.Unlock()
		<-done
		t.Fatal("FIN waited for an in-progress doorbell")
	}
}

func TestFlowFINCompletion(t *testing.T) {
	for _, path := range []string{"completion", "destroy", "cq_lost", "rejected"} {
		t.Run(path, func(t *testing.T) {
			c, b := flowTestConn(t, 0)
			// The earlier data WR and FIN straddle the 32-bit wire sequence wrap.
			c.flow.retired = 1<<32 - 2
			c.flow.next = c.flow.retired
			wr := [1]SendWRDesc{{Opcode: WRSendWithImm}}
			if _, err := c.tryPost(wr[:], nil, immediate{Type: DATA_SEND}, 0, true); err != nil {
				t.Fatal(err)
			}
			if path == "rejected" {
				b.sendLimit = 0
				if c.tryPostFIN() != nil {
					t.Fatal("unposted FIN started a wait")
				}
				return
			}
			wait := c.tryPostFIN()
			if wait == nil || len(b.sent) != 2 || !b.sent[1].Signaled || uint32(b.sent[1].WRID) != 0 {
				t.Fatal("expected a signaled FIN at wire sequence zero", b.sent)
			}
			if err := c.finishSend(^uint32(0)); err != nil {
				t.Fatal(err)
			}
			select {
			case <-wait:
				t.Fatal("earlier data completion released FIN")
			default:
			}
			if path == "completion" {
				if err := c.finishSend(0); err != nil {
					t.Fatal(err)
				}
			} else {
				if path == "cq_lost" {
					p := c.transport.poller
					if err := p.call(func() error { p.fail(errors.New("CQ lost")); return nil }); err != nil {
						t.Fatal(err)
					}
					select {
					case <-p.cqFailed:
					default:
						t.Fatal("CQ loss did not wake FIN waiters")
					}
					// Losing a CQ aborts the wait. Only destruction can
					// retire the remaining sequence without its CQE.
					if !c.flowHasTail() || c.tryPostFIN() != nil {
						t.Fatal("invalid FIN ledger after CQ loss")
					}
				}
				c.destroyFlow()
			}
			select {
			case <-wait:
			default:
				t.Fatal("FIN waiter survived", path)
			}
		})
	}
}

func TestTXBlockGenerationSkipsEmptyHandleOnReuse(t *testing.T) {
	p, _ := openPool(t, &poolTestBackend{FakeVerbs: NewFakeVerbs()}, 1, false)
	// The first free block in slab zero has a valid BlockID of zero.
	p.meta(0).state.Store(uint64(^uint32(0)) << 32)
	h, err := p.tryAllocBlock(256, useTX)
	if err != nil {
		t.Fatal(err)
	}
	if h.ID != 0 || h.gen != 1 {
		t.Errorf("generation wrap produced %+v", h)
	}
	if !p.release(h) {
		t.Fatal("failed to release wrapped block")
	}
}

// Arm both data queues before either side can see the other's lease request.
func TestFlowDuplexLeaseMinimumDataWindow(t *testing.T) {
	for _, data := range []int{1, 2, 3, 4, 8, 16} {
		t.Run(strconv.Itoa(data), func(t *testing.T) { testFlowDuplexLease(t, data) })
	}
}

func testFlowDuplexLease(t *testing.T, data int) {
	backend := NewFakeVerbs()
	cfg := Config{DataMode: DataModeWriteImmOnly, RQDepth: 9 + data, RecvRefillBatch: 1, Backend: backend}
	a, b := connectTestPair(t, cfg)
	done := make(chan error, 2)
	for _, c := range []*RDMAConnection{a, b} {
		c.SetWriteTimeout(500 * time.Millisecond)
		if err := backend.SetCompletionDelay(c.transport.qp, true); err != nil {
			t.Fatal(err)
		}
		go func(c *RDMAConnection) {
			for i := 0; i < 64; i++ {
				if _, err := c.Write([]byte("x")); err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}(c)
	}
	awaitTransport(t, "both requests posted", func() bool { return a.manager.Stats().LeaseRequests == 1 && b.manager.Stats().LeaseRequests == 1 })
	for _, c := range []*RDMAConnection{a, b} {
		if err := backend.SetCompletionDelay(c.transport.qp, false); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		if err := <-done; err != nil {
			for _, c := range []*RDMAConnection{a, b} {
				f := &c.flow
				f.sqMu.Lock()
				t.Logf("qpn=%d data=%d ctrl=%d pending=%d/%d yields=%t, counts req/grant/write/credit=%d/%d/%d/%d", c.transport.qp.Number, f.data, f.ctrl, f.pendingData, f.pendingCtrl, f.minDataForControl > 0, c.manager.Stats().LeaseRequests, c.manager.Stats().LeaseGrants, c.manager.Stats().WriteChains, c.manager.Stats().CtrlCreditsSent)
				f.sqMu.Unlock()
			}
			t.Error(err)
		}
	}
}

func TestFlowLastDataTieUsesOOBAddressForEqualQPN(t *testing.T) {
	left := &net.TCPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 8080}
	right := &net.TCPAddr{IP: net.IPv4(192, 0, 2, 2), Port: 8080}
	c := RDMAConnection{
		transport: &managedQP{qp: &QP{Number: 7}}, local: left, remote: right,
		peer: HelloFrame{QPN: 7, ReservedCtrlCredits: 8, InitialDataRQCredits: 1},
	}
	if err := c.initPeerCredits(); err != nil {
		t.Fatal(err)
	}
	yield := c.flow.minDataForControl
	c.local, c.remote = right, left
	if err := c.initPeerCredits(); err != nil {
		t.Fatal(err)
	}
	if c.flow.minDataForControl == yield {
		t.Fatal("equal device-local QPNs did not select opposite endpoints")
	}
}
