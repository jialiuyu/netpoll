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
	"bytes"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bytedance/gopkg/lang/mcache"

	"github.com/cloudwego/netpoll"
)

// A backing carries one reference for each unread range and each exposed view.
// The original pool reference transfers from the poller to this backing. Only
// the last reader/slice reference recycles the descriptor's hardware resource.
type readBacking struct {
	seg     rxSegment
	data    []byte
	refs    atomic.Int32
	views   int
	cached  bool
	spilled bool
}

type readRange struct {
	block      *readBacking
	begin, end int
}

// One lock protects worker-side ownership across the primary reader and slices.
// The CQ owner only publishes descriptors on the SPSC ring.
type readStream struct {
	mu               sync.Mutex
	released         *sync.Cond
	conn             *RDMAConnection
	recycle          func(rxSegment)
	forceCredit      func()
	descriptorCredit func(int)
	spillReleased    bool
	ringFIFO         []*readBacking
	live, recvSlots  int
	ringBytes        int64
	stopped          bool
}

// RDMAReader implements the blocking netpoll.Reader contract. Detached slices
// share their backing blocks and own independent read cursors.
type RDMAReader struct {
	stream    *readStream
	primary   bool
	op        sync.Mutex // serializes waits and cursor advances on this view
	available atomic.Int64
	parts     []readRange
	buffered  int
	exposed   []*readBacking
	scratch   [][]byte
	endErr    error
}

var _ netpoll.Reader = (*RDMAReader)(nil)

func newRDMAReader(c *RDMAConnection) *RDMAReader {
	s := &readStream{
		conn:             c,
		recycle:          c.recycleSegment,
		forceCredit:      func() { c.returnRingCredit(0, true) },
		descriptorCredit: c.returnDataCredit,
	}
	s.released = sync.NewCond(&s.mu)
	return &RDMAReader{stream: s, primary: true}
}

// publish is single-producer, accepts the descriptor's ownership on success,
// and leaves notification coalescing to the poller.
func (r *RDMAReader) publish(seg rxSegment) bool {
	ring := r.stream.conn.rx
	if seg.kind > rxSegEOF || (seg.kind == rxSegEOF) != (seg.length == 0) ||
		ring.head.Load()-ring.tail.Load() == uint32(len(ring.entries)) {
		return false
	}
	// Account before publishing head: the worker may consume the bytes as soon
	// as it sees the descriptor. With one producer the checked slot stays free.
	r.available.Add(int64(seg.length))
	return ring.push(seg)
}

func (r *RDMAReader) Len() int { return int(r.available.Load()) }

func (r *RDMAReader) lock() {
	r.op.Lock()
	r.stream.mu.Lock()
}

func (r *RDMAReader) unlock() {
	r.stream.mu.Unlock()
	r.op.Unlock()
}

func (r *RDMAReader) ingest() {
	if !r.primary {
		return
	}
	s := r.stream
	ring := s.conn.rx
	// Bound this drain to the batch already published. A continuously active
	// producer cannot starve a worker whose requested bytes are already here.
	count := ring.head.Load() - ring.tail.Load()
	credits := 0
	for ; count > 0; count-- {
		seg, _ := ring.pop()
		// WRITE's WQE has already been reposted. This credit protects the
		// space to describe one complete wave, independent of the byte window.
		if seg.flags&deferredRQCredit != 0 {
			seg.flags &^= deferredRQCredit
			credits++
		}
		if seg.kind == rxSegEOF {
			r.endErr = netpoll.Exception(netpoll.ErrEOF, "RDMA stream")
			continue
		}
		v, ok := s.conn.pool.lookup(BlockID(seg.blockID))
		end := uint64(seg.offset) + uint64(seg.length)
		if !ok || end > uint64(len(v.Bytes)) {
			r.endErr = closedCause(errors.New("invalid receive segment range"))
			r.available.Add(-int64(seg.length))
			if ok {
				s.recycle(seg)
			}
			continue
		}
		b := &readBacking{seg: seg, data: v.Bytes[seg.offset:end:end]}
		b.refs.Store(1)
		s.live++
		switch seg.kind {
		case rxSegWriteRing:
			s.ringFIFO = append(s.ringFIFO, b)
			s.ringBytes += int64(seg.length)
		case rxSegRecvSlot:
			s.recvSlots++
		}
		r.parts = append(r.parts, readRange{b, 0, len(b.data)})
		r.buffered += len(b.data)
	}
	if credits > 0 {
		s.descriptorCredit(credits)
	}
}

func cachedBacking(src []byte) *readBacking {
	p := mcache.Malloc(len(src))
	copy(p, src)
	b := &readBacking{data: p, cached: true}
	b.refs.Store(1)
	return b
}

func (s *readStream) drop(b *readBacking) {
	if b.refs.Add(-1) != 0 {
		return
	}
	if b.cached {
		mcache.Free(b.data)
		b.data = nil
		return
	}
	if b.seg.kind == rxSegWriteRing {
		// The writer must never wrap onto an earlier outstanding slice.
		for len(s.ringFIFO) != 0 && s.ringFIFO[0].refs.Load() == 0 {
			head := s.ringFIFO[0]
			s.ringFIFO[0] = nil
			s.ringFIFO = s.ringFIFO[1:]
			s.ringBytes -= int64(head.seg.length)
			s.recycle(head.seg)
			s.spillReleased = s.spillReleased || head.spilled
			s.live--
		}
	} else {
		if b.seg.kind == rxSegRecvSlot {
			s.recvSlots--
		}
		s.recycle(b.seg)
		s.spillReleased = s.spillReleased || b.spilled
		s.live--
	}
	if s.live == 0 && s.stopped {
		s.released.Broadcast()
	}
}

// Batch forced credits across a spill. When an older exposed ring range
// blocks reclamation, the operation releasing that range sends the credits.
func (s *readStream) flushSpill() {
	if s.spillReleased {
		s.spillReleased = false
		s.forceCredit()
	}
}

// spill runs only when a read needs more input. It frees receive capacity before
// the sender's window fills, preserving any view already exposed to the caller.
func (r *RDMAReader) spill() {
	s := r.stream
	cfg := &s.conn.cfg
	slots := cfg.RQDepth - reservedCtrl - reservedFin
	spillRX := slots > 0 && s.recvSlots*4 >= 3*slots
	spillRing := cfg.WriteTargetMode == WriteTargetStaticRing && s.ringBytes*4 >= int64(cfg.StaticRingSize)*3
	if spillRX || spillRing {
		r.copyForSpill(spillRX, spillRing)
		if s.spillReleased {
			s.flushSpill()
			return
		}
	}
	// The peer cannot reuse a freed slot until it has been reposted and
	// credited. Similarly, reclaimed ring bytes may still be below their
	// credit threshold. Flush those returns before a blocking read strands
	// both ends below their otherwise independent batching thresholds.
	data, ring := s.conn.unadvertisedReturns()
	if data > 0 && (s.recvSlots+data)*4 >= 3*slots ||
		ring > 0 && (s.ringBytes+int64(ring))*4 >= int64(cfg.StaticRingSize)*3 {
		s.forceCredit()
	}
}

func (r *RDMAReader) copyForSpill(spillRX, spillRing bool) {
	s := r.stream
	for i := range r.parts {
		p := &r.parts[i]
		b := p.block
		if b.cached || b.seg.flags&flagReadExposed != 0 || b.refs.Load() != 1 {
			continue
		}
		if (b.seg.kind != rxSegRecvSlot || !spillRX) && (b.seg.kind != rxSegWriteRing || !spillRing) {
			continue
		}
		cp := cachedBacking(b.data[p.begin:p.end])
		*p = readRange{cp, 0, len(cp.data)}
		b.spilled = true
		s.drop(b)
		s.conn.manager.stats.ReaderSpillCount.Add(1)
	}
}

// wait returns with the worker mutex held. The deadline uses the start of this
// operation so partial arrivals never restart a relative timeout.
func (r *RDMAReader) wait(n int, start time.Time) error {
	s := r.stream
	for {
		r.ingest()
		if r.buffered >= n {
			return nil
		}
		if r.endErr != nil {
			return r.endErr
		}
		if !r.primary {
			return netpoll.Exception(netpoll.ErrEOF, "RDMA slice")
		}
		if s.stopped {
			return netpoll.Exception(netpoll.ErrConnClosed, "RDMA reader")
		}
		select {
		case <-s.conn.closing:
			return netpoll.Exception(netpoll.ErrConnClosed, "RDMA reader")
		default:
		}
		r.spill()
		var timer *time.Timer
		var timeout <-chan time.Time
		if limit := s.conn.readLimit(start); !limit.IsZero() {
			delay := time.Until(limit)
			if delay <= 0 {
				return netpoll.Exception(netpoll.ErrReadTimeout, "RDMA reader")
			}
			timer = time.NewTimer(delay)
			timeout = timer.C
		}
		s.mu.Unlock()
		select {
		case <-s.conn.readWake:
		case <-s.conn.closing:
		case <-timeout:
		}
		if timer != nil {
			timer.Stop()
		}
		s.mu.Lock()
	}
}

// consume transfers the first n bytes to dst when supplied, dropping each
// fully consumed backing immediately unless a slice or exposed view retains it.
func (r *RDMAReader) consume(n int, dst []byte) {
	r.buffered -= n
	r.available.Add(-int64(n))
	r.removePrefix(n, dst)
}

func (r *RDMAReader) removePrefix(n int, dst []byte) {
	for n > 0 {
		p := &r.parts[0]
		take := p.end - p.begin
		if take > n {
			take = n
		}
		if dst != nil {
			copy(dst, p.block.data[p.begin:p.begin+take])
			dst = dst[take:]
		}
		p.begin += take
		n -= take
		if p.begin == p.end {
			r.stream.drop(p.block)
			r.parts[0] = readRange{}
			r.parts = r.parts[1:]
		}
	}
	r.stream.flushSpill()
}

func (r *RDMAReader) expose(p readRange, n int) []byte {
	b := p.block
	if len(r.exposed) == 0 || r.exposed[len(r.exposed)-1] != b {
		b.refs.Add(1)
		b.views++
		b.seg.flags |= flagReadExposed
		r.exposed = append(r.exposed, b)
	}
	return b.data[p.begin : p.begin+n : p.begin+n]
}

func (r *RDMAReader) view(n int, peek bool) []byte {
	if n == 0 {
		return nil
	}
	p := r.parts[0]
	if n <= p.end-p.begin {
		result := r.expose(p, n)
		if !peek {
			r.consume(n, nil)
		}
		return result
	}
	buf := mcache.Malloc(n)
	if !peek {
		r.consume(n, buf)
		r.scratch = append(r.scratch, buf)
		return buf[:n:n]
	}

	// The copied prefix becomes the first unread range. A cross-node peek
	// can then release every fully copied, unexposed MR without advancing Len.
	old := r.parts
	r.removePrefix(n, buf)
	b := &readBacking{data: buf, cached: true}
	b.refs.Store(1)
	// Crossing a boundary guarantees at least one vacant descriptor
	// immediately before the unread suffix in the original slice.
	r.parts = old[len(old)-len(r.parts)-1:]
	r.parts[0] = readRange{b, 0, n}
	return r.expose(r.parts[0], n)
}

func (r *RDMAReader) readView(n int, peek bool) ([]byte, error) {
	if n <= 0 {
		return nil, nil
	}
	r.lock()
	defer r.unlock()
	if err := r.wait(n, time.Now()); err != nil {
		return nil, err
	}
	return r.view(n, peek), nil
}

func (r *RDMAReader) Next(n int) ([]byte, error) { return r.readView(n, false) }
func (r *RDMAReader) Peek(n int) ([]byte, error) { return r.readView(n, true) }

func (r *RDMAReader) Until(delim byte) ([]byte, error) {
	r.lock()
	defer r.unlock()
	start := time.Now()
	scanned, idx := 0, 0
	for {
		if err := r.wait(scanned+1, start); err != nil {
			return r.view(r.buffered, false), err
		}
		for ; idx < len(r.parts); idx++ {
			p := r.parts[idx]
			if found := bytes.IndexByte(p.block.data[p.begin:p.end], delim); found >= 0 {
				return r.view(scanned+found+1, false), nil
			}
			scanned += p.end - p.begin
		}
	}
}

func (r *RDMAReader) Skip(n int) error {
	if n <= 0 {
		return nil
	}
	r.lock()
	defer r.unlock()
	if err := r.wait(n, time.Now()); err != nil {
		return err
	}
	r.consume(n, nil)
	return nil
}

func (r *RDMAReader) Read(dst []byte) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	r.lock()
	defer r.unlock()
	if err := r.wait(1, time.Now()); err != nil {
		return 0, err
	}
	n := len(dst)
	if n > r.buffered {
		n = r.buffered
	}
	r.consume(n, dst)
	return n, nil
}

func (r *RDMAReader) ReadBinary(n int) ([]byte, error) {
	if n <= 0 {
		return nil, nil
	}
	r.lock()
	defer r.unlock()
	if err := r.wait(n, time.Now()); err != nil {
		return nil, err
	}
	res := make([]byte, n)
	r.consume(n, res)
	return res, nil
}

func (r *RDMAReader) ReadByte() (byte, error) {
	var b [1]byte
	_, err := r.Read(b[:])
	return b[0], err
}

func (r *RDMAReader) ReadString(n int) (string, error) {
	if n <= 0 {
		return "", nil
	}
	r.lock()
	defer r.unlock()
	if err := r.wait(n, time.Now()); err != nil {
		return "", err
	}
	var b strings.Builder
	b.Grow(n)
	left := n
	for _, p := range r.parts {
		end := p.end
		if end-p.begin > left {
			end = p.begin + left
		}
		b.Write(p.block.data[p.begin:end])
		left -= end - p.begin
		if left == 0 {
			break
		}
	}
	r.consume(n, nil)
	return b.String(), nil
}

func (r *RDMAReader) Slice(n int) (netpoll.Reader, error) {
	r.lock()
	defer r.unlock()
	child := &RDMAReader{stream: r.stream}
	if n <= 0 {
		return child, nil
	}
	if err := r.wait(n, time.Now()); err != nil {
		return nil, err
	}
	left := n
	for _, p := range r.parts {
		if p.end-p.begin > left {
			p.end = p.begin + left
		}
		p.block.refs.Add(1)
		child.parts = append(child.parts, p)
		left -= p.end - p.begin
		if left == 0 {
			break
		}
	}
	child.buffered = n
	child.available.Store(int64(n))
	r.consume(n, nil)
	r.releaseViews()
	r.stream.flushSpill()
	return child, nil
}

func (r *RDMAReader) releaseViews() {
	for i, b := range r.exposed {
		b.views--
		if b.views == 0 {
			b.seg.flags &^= flagReadExposed
		}
		r.stream.drop(b)
		r.exposed[i] = nil
	}
	r.exposed = r.exposed[:0]
	for i, p := range r.scratch {
		mcache.Free(p)
		r.scratch[i] = nil
	}
	r.scratch = r.scratch[:0]
}

func (r *RDMAReader) Release() error {
	s := r.stream
	s.mu.Lock()
	defer s.mu.Unlock()
	held := len(r.exposed) != 0
	r.releaseViews()
	// Release on a detached Slice hands back its transport resources. Keep any
	// unread bytes independently readable, including after connection shutdown.
	if !r.primary {
		held = r.detachUnread() || held
	}
	s.flushSpill()
	if held {
		// A blocked root read can now spill a formerly exposed/shared range.
		select {
		case s.conn.readWake <- struct{}{}:
		default:
		}
	}
	return nil
}

// detachUnread replaces the reader's remaining MR references with independent
// copies. Exposed views and child readers retain their own references.
func (r *RDMAReader) detachUnread() bool {
	changed := false
	for i := range r.parts {
		p := &r.parts[i]
		if p.block.cached {
			continue
		}
		old := p.block
		b := cachedBacking(old.data[p.begin:p.end])
		*p = readRange{b, 0, len(b.data)}
		r.stream.drop(old)
		changed = true
	}
	return changed
}

// shutdown runs after fencing the QP and stopping the sole publisher. Exposed
// slices stay valid until Release. An ordered peer close leaves the final bytes
// readable after the QP and pool are gone.
func (r *RDMAReader) shutdown() {
	s := r.stream
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopped = true
	r.ingest()
	if errors.Is(r.endErr, netpoll.ErrEOF) && s.conn.closeBy.Load() != 1 {
		r.detachUnread()
	} else {
		r.consume(r.buffered, nil)
	}
	for s.live != 0 {
		s.released.Wait()
	}
}
