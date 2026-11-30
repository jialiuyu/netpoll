// Copyright 2026 CloudWeGo Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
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
	"math"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/bytedance/gopkg/lang/mcache"

	"github.com/cloudwego/netpoll"
)

var _ netpoll.Writer = (*RDMAWriter)(nil)

var (
	errWriterBusy  = netpoll.Exception(netpoll.ErrConcurrentAccess, "RDMA writer")
	errWriterRange = errors.New("rdma: invalid write buffer size or offset")
)

// writeStorage owns one software reference. WriteDirect can split it into
// several disjoint writable slices; all of them travel with the writer.
type writeStorage struct {
	data   []byte
	pool   *mrPool
	block  mrBlock
	mr     blockView
	cached bool
	parts  int
}
type writePart struct {
	store      *writeStorage
	start, end int
}

func (p writePart) bytes() []byte { return p.store.data[p.start:p.end:p.end] }
func (p writePart) length() int   { return p.end - p.start }
func (p writePart) release() {
	s := p.store
	s.parts--
	if s.parts != 0 {
		return
	}
	if s.pool != nil {
		s.pool.release(s.block)
	} else if s.cached {
		mcache.Free(s.data)
	}
}

// RDMAWriter stages an ordered byte stream, with registered storage kept alive
// until each posted send has taken its DMA reference.
type RDMAWriter struct {
	c            *RDMAConnection
	mu           sync.Mutex // single business writer; never used by a CQ completion
	parts        []writePart
	size         atomic.Int64
	batchStorage *sendBatch // allocated on the first Flush and reused by the single writer
	ringPos      uint64     // sender-owned cursor in the peer's static ring
}

func newRDMAWriter(c *RDMAConnection) *RDMAWriter { return &RDMAWriter{c: c} }
func (w *RDMAWriter) enter() error {
	if !w.mu.TryLock() {
		if w.c.closeBy.Load() != 0 || w.c.writePoisoned.Load() {
			return w.c.closedError()
		}
		return errWriterBusy
	}
	if w.c.closeBy.Load() != 0 || w.c.writePoisoned.Load() {
		w.mu.Unlock()
		return w.c.closedError()
	}
	return nil
}

// Close marks the connection before joining the current Flush. Once it
// releases the lock, no future writer needs the reusable WR descriptors.
func (w *RDMAWriter) stopFlush() {
	w.mu.Lock()
	w.batchStorage = nil
	w.mu.Unlock()
}
func (w *RDMAWriter) shutdown()      { w.mu.Lock(); w.trim(0); w.mu.Unlock() }
func (w *RDMAWriter) MallocLen() int { return int(w.size.Load()) }

func (w *RDMAWriter) checkedSize(n int) bool {
	// mcache indexes buckets up to 2^45. Check the total before adding n.
	return n >= 0 && uint64(n) <= 1<<45 && n <= math.MaxInt-w.MallocLen()
}

func (w *RDMAWriter) registered(block mrBlock) writePart {
	v, _ := w.c.pool.lookup(block.ID) // the new block owns a software reference
	return writePart{store: &writeStorage{data: v.Bytes, mr: v, pool: w.c.pool, block: block, parts: 1}}
}

func cachedPart(n int) writePart {
	return writePart{store: &writeStorage{data: mcache.Malloc(n), cached: true, parts: 1}, end: n}
}

func (w *RDMAWriter) newPart(n int, deadline time.Time) (writePart, error) {
	if n > maxLeaseExtentBytes {
		return cachedPart(n), nil
	}
	block, err := w.c.allocTX(n, deadline)
	if err != nil {
		return writePart{}, err
	}
	p := w.registered(block)
	p.end = n
	return p, nil
}

func (w *RDMAWriter) malloc(n int, deadline time.Time) ([]byte, error) {
	if !w.checkedSize(n) {
		return nil, errWriterRange
	}
	if n == 0 {
		return []byte{}, nil
	}
	if len(w.parts) != 0 {
		tail := &w.parts[len(w.parts)-1]
		if tail.store.pool != nil && tail.store.parts == 1 && n <= len(tail.store.data)-tail.end {
			from := tail.end
			tail.end += n
			w.size.Add(int64(n))
			return tail.store.data[from:tail.end:tail.end], nil
		}
	}
	p, err := w.newPart(n, deadline)
	if err != nil {
		return nil, err
	}
	w.parts = append(w.parts, p)
	w.size.Add(int64(n))
	return p.bytes(), nil
}

func (w *RDMAWriter) Malloc(n int) ([]byte, error) {
	if err := w.enter(); err != nil {
		return nil, err
	}
	defer w.mu.Unlock()
	return w.malloc(n, w.c.writeLimit())
}

func (w *RDMAWriter) inlineLimit() int {
	n := w.c.cfg.MaxInlineData
	if peer := uint64(w.c.peer.MaxInlineData); uint64(n) > peer {
		n = int(peer)
	}
	return n
}

func borrowedPart(data []byte) writePart {
	return writePart{store: &writeStorage{data: data, parts: 1}, end: len(data)}
}

func (w *RDMAWriter) appendBytes(data []byte, deadline time.Time) (int, error) {
	if !w.checkedSize(len(data)) {
		return 0, errWriterRange
	}
	if len(data) == 0 {
		return 0, nil
	}
	if len(data) <= w.inlineLimit() {
		w.parts = append(w.parts, borrowedPart(data))
		w.size.Add(int64(len(data)))
		return len(data), nil
	}
	dst, err := w.malloc(len(data), deadline)
	if err != nil {
		return 0, err
	}
	return copy(dst, data), nil
}

func (w *RDMAWriter) WriteBinary(data []byte) (int, error) {
	if err := w.enter(); err != nil {
		return 0, err
	}
	defer w.mu.Unlock()
	return w.appendBytes(data, w.c.writeLimit())
}

func (w *RDMAWriter) WriteString(s string) (int, error) {
	// Borrowed slices are only read. A later non-inline post first copies into MR storage.
	return w.WriteBinary(unsafe.Slice(unsafe.StringData(s), len(s)))
}

func (w *RDMAWriter) WriteByte(b byte) error {
	if err := w.enter(); err != nil {
		return err
	}
	defer w.mu.Unlock()
	dst, err := w.malloc(1, w.c.writeLimit())
	if err == nil {
		dst[0] = b
	}
	return err
}

func (w *RDMAWriter) insert(i int, p writePart) {
	w.parts = append(w.parts, writePart{})
	copy(w.parts[i+1:], w.parts[i:])
	w.parts[i] = p
}

func (w *RDMAWriter) WriteDirect(data []byte, remain int) error {
	if err := w.enter(); err != nil {
		return err
	}
	defer w.mu.Unlock()
	if remain < 0 || remain > w.MallocLen() || !w.checkedSize(len(data)) {
		return errWriterRange
	}
	if len(data) == 0 {
		return nil
	}
	p := borrowedPart(data)
	if len(data) > w.inlineLimit() {
		var err error
		p, err = w.newPart(len(data), w.c.writeLimit())
		if err != nil {
			return err
		}
		copy(p.bytes(), data)
	}
	pos := w.MallocLen() - remain
	i := 0
	for i < len(w.parts) && pos >= w.parts[i].length() {
		pos -= w.parts[i].length()
		i++
	}
	if pos > 0 {
		tail := w.parts[i]
		tail.start += pos
		tail.store.parts++
		w.parts[i].end = tail.start
		i++
		w.insert(i, tail)
	}
	w.insert(i, p)
	w.size.Add(int64(len(data)))
	return nil
}

func (w *RDMAWriter) trim(n int) {
	for len(w.parts) > 0 && w.MallocLen() > n {
		i := len(w.parts) - 1
		discard := w.MallocLen() - n
		p := &w.parts[i]
		if discard < p.length() {
			p.end -= discard
			w.size.Add(-int64(discard))
			break
		}
		w.size.Add(-int64(p.length()))
		p.release()
		*p = writePart{}
		w.parts = w.parts[:i]
	}
}

func (w *RDMAWriter) MallocAck(n int) error {
	if err := w.enter(); err != nil {
		return err
	}
	defer w.mu.Unlock()
	if n < 0 || n > w.MallocLen() {
		return errWriterRange
	}
	w.trim(n)
	return nil
}

func (w *RDMAWriter) Append(src netpoll.Writer) error {
	if err := w.enter(); err != nil {
		return err
	}
	defer w.mu.Unlock()
	switch s := src.(type) {
	case *RDMAWriter:
		if s == nil {
			return nil
		}
		if s == w {
			return errors.New("rdma: cannot append writer to itself")
		}
		if err := s.enter(); err != nil {
			return err
		}
		defer s.mu.Unlock()
		if !w.checkedSize(s.MallocLen()) {
			return errWriterRange
		}
		if w.c.pool == s.c.pool {
			w.parts = append(w.parts, s.parts...)
			w.size.Add(s.size.Swap(0))
			s.parts = nil
			return nil
		}
		return w.copyOtherPool(s)
	case *netpoll.LinkBuffer:
		if s == nil {
			return nil
		}
		n := s.Len() + s.MallocLen()
		if n == 0 {
			return nil
		}
		before := w.MallocLen()
		dst, err := w.malloc(n, w.c.writeLimit())
		if err != nil {
			return err
		}
		if err = s.Flush(); err != nil {
			w.trim(before)
			return err
		}
		buf, err := s.Next(n)
		if err != nil {
			w.trim(before)
			return err
		}
		copy(dst, buf)
		return s.Release()
	default:
		return netpoll.Exception(netpoll.ErrUnsupported, "append RDMA writer")
	}
}

// lkeys are scoped to the source protection domain. Copy while holding the
// source writer, but never block its Close on the destination's MR pool.
func (w *RDMAWriter) copyOtherPool(s *RDMAWriter) error {
	n := s.MallocLen()
	if n == 0 {
		return nil
	}
	var dst writePart
	if n <= maxLeaseExtentBytes {
		block, err := w.c.pool.tryAllocBlock(n, useTX)
		if err == nil {
			dst = w.registered(block)
			dst.end = n
		} else if !errors.Is(err, ErrPoolBusy) {
			return err
		}
	}
	if dst.store == nil {
		dst = cachedPart(n) // Flush moves the bytes into local registered storage.
	}
	off := 0
	for _, part := range s.parts {
		off += copy(dst.store.data[off:], part.bytes())
	}
	w.parts = append(w.parts, dst)
	w.size.Add(int64(n))
	s.trim(0)
	return nil
}

func (w *RDMAWriter) consume(n int) {
	w.size.Add(-int64(n))
	for n > 0 {
		p := &w.parts[0]
		if n < p.length() {
			p.start += n
			return
		}
		n -= p.length()
		p.release()
		*p = writePart{}
		if len(w.parts) == 1 {
			w.parts = w.parts[:0]
			return
		}
		w.parts = w.parts[1:]
	}
}

// The leading cached bytes may need the last TX block held by a later
// fragment of this very Flush (for example, after WriteDirect). Move that
// storage to mcache before waiting, preserving any slices split across parts.
// The pool allows reuse only after prior DMA references have retired.
func (w *RDMAWriter) releaseStagedTX() int {
	for _, p := range w.parts[1:] {
		s := p.store
		if s.pool == nil {
			continue
		}
		data := mcache.Malloc(len(s.data))
		copy(data, s.data)
		s.pool.release(s.block)
		*s = writeStorage{data: data, cached: true, parts: s.parts}
		return len(data)
	}
	return 0
}

// prepare converts the leading unregistered storage into TX blocks. Once a
// prefix is ready, pressure on the pool sends that prefix before requesting
// another block. This avoids waiting while pinning an entire large Flush.
func (w *RDMAWriter) prepare(limit int, inline bool, deadline time.Time) (int, error) {
	ready := 0
	for i := 0; i < len(w.parts) && ready < limit && i < 128; i++ {
		p := w.parts[i]
		if p.store.pool == nil && (!inline || p.length() > w.inlineLimit()) {
			n := lesser(p.length(), maxLeaseExtentBytes)
			allocSize := n
			if p.store.cached && len(p.store.data) <= maxLeaseExtentBytes {
				// A staged TX suffix can be smaller than the only available class.
				allocSize = len(p.store.data)
			}
			block, err := w.c.pool.tryAllocBlock(allocSize, useTX)
			if errors.Is(err, ErrPoolBusy) {
				if ready > 0 {
					break
				}
				if size := w.releaseStagedTX(); size != 0 {
					allocSize = size
					n = lesser(n, size)
				}
				block, err = w.c.allocTX(allocSize, deadline)
			}
			if err != nil {
				return 0, err
			}
			local := w.registered(block)
			local.end = n
			copy(local.bytes(), p.bytes()[:n])
			if n < p.length() {
				w.parts[i].start += n
				w.insert(i, local)
			} else {
				p.release()
				w.parts[i] = local
			}
			p = local
		}
		ready += p.length()
	}
	return lesser(ready, limit), nil
}

type writeTarget struct {
	extents       []LeaseExtent
	index, offset int
}

func (t *writeTarget) advance(n int) {
	for n > 0 && len(t.extents) > 0 {
		left := int(t.extents[t.index].Length) - t.offset
		if n < left {
			t.offset += n
			return
		}
		t.index++
		t.offset = 0
		n -= left
	}
}

type sendBatch struct {
	wrs      [128]SendWRDesc
	blocks   [128]mrBlock
	n, bytes int
	used     int // largest prefix touched during the current Flush
}

// batch walks the local slices and remote extents together. Each WR is
// contained within one registered block on each side, even at a ring wrap.
func (w *RDMAWriter) batch(batch *sendBatch, target writeTarget, msg MsgType, maxBytes, maxWR int) {
	batch.n, batch.bytes = 0, 0
	defer func() {
		if batch.n > batch.used {
			batch.used = batch.n
		}
	}()
	segment := w.c.cfg.WriteSegmentSize
	if msg == DATA_SEND {
		segment = int(w.c.peer.RecvSlotSize)
	}
	for _, p := range w.parts {
		for off := p.start; off < p.end && batch.bytes < maxBytes && batch.n < maxWR; {
			n := lesser(p.end-off, maxBytes-batch.bytes)
			if segment > 0 {
				n = lesser(n, segment)
			}
			wr := SendWRDesc{Opcode: WRWrite}
			if msg == DATA_SEND {
				wr.Opcode = WRSendWithImm
			}
			if len(target.extents) > 0 {
				e := target.extents[target.index]
				n = lesser(n, int(e.Length)-target.offset)
				wr.RemoteAddr = e.RAddr + uint64(target.offset)
				wr.RKey = e.RKey
				target.advance(n)
			}
			var block mrBlock
			if msg == DATA_SEND && n <= w.inlineLimit() {
				wr.Inline = p.store.data[off : off+n]
			} else {
				wr.Local = SGE{Addr: p.store.mr.Addr + uint64(off), LKey: p.store.mr.LKey, Length: uint32(n)}
				block = p.store.block
			}
			batch.blocks[batch.n] = block
			batch.wrs[batch.n] = wr
			batch.n++
			batch.bytes += n
			off += n
		}
		if batch.n == maxWR || batch.bytes == maxBytes {
			return
		}
	}
}

func wrLength(wr SendWRDesc) int {
	if wr.Inline != nil {
		return len(wr.Inline)
	}
	return int(wr.Local.Length)
}

func (w *RDMAWriter) idleWithin(timeout time.Duration) bool {
	if w.mu.TryLock() {
		empty := w.MallocLen() == 0
		w.mu.Unlock()
		return empty
	}
	if timeout <= 0 {
		return false
	}
	end := time.Now().Add(timeout)
	for {
		left := time.Until(end)
		if left <= 0 {
			return false
		}
		if left > 100*time.Microsecond {
			left = 100 * time.Microsecond
		}
		time.Sleep(left)
		if w.mu.TryLock() {
			empty := w.MallocLen() == 0
			w.mu.Unlock()
			return empty
		}
	}
}

func (w *RDMAWriter) checkDeadline(deadline time.Time) error {
	select {
	case <-w.c.closing:
		return w.c.closedError()
	default:
	}
	deadline = w.c.effectiveWriteLimit(deadline)
	if !deadline.IsZero() && !time.Now().Before(deadline) {
		return errWriteExpired
	}
	return nil
}

// limits rechecks the shared byte window after registering for a wake from
// another connection. SQ and peer credit updates already signal this writer.
func (w *RDMAWriter) limits(kind MsgType, deadline time.Time) (int, int, error) {
	for {
		if err := w.checkDeadline(deadline); err != nil {
			return 0, 0, err
		}
		slots, data, ring, window := w.c.sendLimits()
		if window == 0 {
			w.c.armWindowWait()
			slots, data, ring, window = w.c.sendLimits()
		}
		if slots > 128 {
			slots = 128
		}
		if kind == DATA_SEND {
			slots = lesser(slots, data)
		} else if data == 0 {
			slots = 0
		}
		byteLimit := window
		if kind == DATA_WRITE_RING {
			byteLimit = lesser(window, ring)
		}
		if slots > 0 && byteLimit > 0 {
			return slots, byteLimit, nil
		}
		if data == 0 {
			w.c.manager.stats.SendCreditWaits.Add(1)
		}
		if window == 0 {
			w.c.manager.stats.SendWindowWaits.Add(1)
		}
		if kind == DATA_WRITE_RING && ring == 0 {
			w.c.manager.stats.RingCreditWaits.Add(1)
		}
		if err := w.c.waitWrite(deadline); err != nil {
			return 0, 0, err
		}
	}
}

// Under MR pressure a writer may need its own completion before it can
// allocate for the next SEND. Force a fence when the pool cannot grow and
// this batch is using the last globally available block of a class.
func (w *RDMAWriter) signalSend(batch *sendBatch) bool {
	pool := w.c.pool
	if pool.stats.PinnedBytes.Load()+uint64(pool.slabSize) <= uint64(pool.maxPinned) {
		return false
	}
	for i, wr := range batch.wrs[:batch.n] {
		if wr.Inline == nil && uint32(pool.classes[batch.blocks[i].ID>>29].free.Load()) == 0 {
			return true
		}
	}
	return false
}

func (w *RDMAWriter) posted(batch *sendBatch, msg immediate, force bool) (int, error) {
	n, err := w.c.tryPost(batch.wrs[:batch.n], batch.blocks[:batch.n], msg, batch.bytes, force)
	if n < 0 || n > batch.n {
		err = errors.New("rdma: backend returned invalid accepted prefix")
		w.c.protocolError(err)
		return 0, closedCause(err)
	}
	bytes := 0
	for _, wr := range batch.wrs[:n] {
		bytes += wrLength(wr)
	}
	if n > 0 {
		w.consume(bytes)
	}
	if n != batch.n && (err == nil || n > 0 && errors.Is(err, ErrPoolBusy)) {
		err = errors.New("rdma: partially posted work request chain")
	}
	if err != nil && !errors.Is(err, ErrPoolBusy) {
		w.c.protocolError(err)
		return bytes, closedCause(err)
	}
	return bytes, err
}

func (w *RDMAWriter) writeWave(batch *sendBatch, kind MsgType, deadline time.Time, started *bool) error {
	slots, budget, err := w.limits(kind, deadline)
	if err != nil {
		return err
	}
	limit := lesser(w.MallocLen(), budget)
	if kind == DATA_WRITE_LEASE {
		limit = lesser(limit, maxLeaseBytes)
	}
	if kind == DATA_WRITE_RING {
		limit = lesser(limit, (1<<23)-1)
	}
	avail, err := w.prepare(limit, kind == DATA_SEND, deadline)
	if err != nil {
		return err
	}
	// A dry walk bounds the lease to what this writer already has prepared.
	// The actual grant may introduce extra extent boundaries and doorbells.
	w.batch(batch, writeTarget{}, kind, avail, slots)
	wave := batch.bytes
	if wave <= 0 {
		return errors.New("rdma: empty write wave")
	}
	if err := w.checkDeadline(deadline); err != nil {
		return err
	}
	msg := immediate{Type: kind}
	if kind == DATA_SEND {
		n, e := w.posted(batch, msg, w.signalSend(batch))
		if n > 0 {
			*started = true
		}
		return e
	}
	var target writeTarget
	if kind == DATA_WRITE_LEASE {
		// A request may already be visible to the peer even when its granted
		// extent never reaches us. A timeout here makes reuse ambiguous.
		*started = true
		grant, e := w.c.requestLease(wave, deadline)
		if e != nil {
			if errors.Is(e, netpoll.ErrWriteTimeout) {
				return e
			}
			return closedCause(e)
		}
		if e = grant.validate(); e != nil {
			return e
		}
		if int(grant.TotalBytes) != wave {
			return errors.New("rdma: unexpected lease size")
		}
		msg.LeaseID = grant.LeaseID
		target.extents = grant.Extents[:grant.Count]
	} else {
		ring := uint64(w.c.peer.StaticRingSize)
		offset := w.ringPos % ring
		base, key := w.c.peer.StaticRingAddr, w.c.peer.StaticRingRKey
		extent := [2]LeaseExtent{{RAddr: base + offset, RKey: key, Length: uint32(ring - offset)}, {RAddr: base, RKey: key, Length: uint32(ring)}}
		target.extents = extent[:]
		msg.TotalWaveWriteBytes = uint32(wave)
	}
	for left := wave; left > 0; {
		slots, budget, err = w.limits(kind, deadline)
		if err != nil {
			return err
		}
		w.batch(batch, target, kind, lesser(left, budget), slots)
		if batch.bytes == left {
			batch.wrs[batch.n-1].Opcode = WRWriteWithImm
		}
		n, e := w.posted(batch, msg, true)
		if n > 0 {
			*started = true
			target.advance(n)
			left -= n
			if kind == DATA_WRITE_RING {
				w.ringPos = (w.ringPos + uint64(n)) % uint64(w.c.peer.StaticRingSize)
			}
		}
		if errors.Is(e, ErrPoolBusy) && n == 0 {
			if e = w.c.waitWrite(deadline); e != nil {
				return e
			}
			continue
		}
		if e != nil {
			return e
		}
	}
	return nil
}

func (w *RDMAWriter) flush(deadline time.Time) (err error) {
	if w.MallocLen() == 0 {
		return nil
	}
	kind := DATA_SEND
	if w.c.cfg.DataMode == DataModeWriteImmOnly || (w.c.cfg.DataMode == DataModeHybrid && w.MallocLen() > w.c.cfg.LargeWriteThreshold) {
		kind = DATA_WRITE_LEASE
		if w.c.cfg.WriteTargetMode == WriteTargetStaticRing {
			kind = DATA_WRITE_RING
		}
	}
	started := false
	defer func() {
		if err != nil && started {
			if errors.Is(err, netpoll.ErrWriteTimeout) {
				w.c.poisonWrite()
			} else {
				w.c.writePoisoned.Store(true)
				w.c.protocolError(err)
			}
		}
	}()
	if w.batchStorage == nil {
		w.batchStorage = new(sendBatch)
	}
	batch := w.batchStorage
	defer func() {
		// Verbs consumes inline bytes by the time posting returns. Do not
		// retain user buffers in scratch descriptors across Flush calls.
		for i := 0; i < batch.used; i++ {
			batch.wrs[i].Inline = nil
		}
		batch.used = 0
	}()
	for w.MallocLen() > 0 {
		err = w.writeWave(batch, kind, deadline, &started)
		if errors.Is(err, ErrPoolBusy) {
			err = w.c.waitWrite(deadline)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (w *RDMAWriter) Flush() error {
	if err := w.enter(); err != nil {
		return err
	}
	defer w.mu.Unlock()
	return w.flush(w.c.writeLimit())
}

// write keeps net.Conn.Write's enqueue and flush indivisible. If it returns
// early, the caller owns the unsent suffix and may safely reuse its input.
func (w *RDMAWriter) write(data []byte) (int, error) {
	if err := w.enter(); err != nil {
		return 0, err
	}
	defer w.mu.Unlock()
	if len(data) == 0 {
		return 0, nil
	}
	before := w.MallocLen()
	deadline := w.c.writeLimit()
	if _, err := w.appendBytes(data, deadline); err != nil {
		return 0, err
	}
	err := w.flush(deadline)
	if err == nil {
		return len(data), nil
	}
	left := w.MallocLen()
	unsent := lesser(left, len(data))
	keep := left - unsent
	if keep > before {
		keep = before
	}
	w.trim(keep)
	return len(data) - unsent, err
}
