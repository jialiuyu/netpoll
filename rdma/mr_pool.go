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

//go:build unix

package rdma

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"golang.org/x/sys/unix"
)

// BlockID encodes a class (3 bits), a pool-wide slab index (9 bits) and
// a block index within that slab (20 bits). Zero is a valid receive slot.
type BlockID uint32

const (
	class4K = iota
	class64K
	class256K
	class1M
	classRing
	numClasses
)

const (
	blockIndexMask = maxBlocksPerSlab - 1
	cacheBatch     = 16
	dmaUnit        = 1 << 16
	generationUnit = 1 << 32
)

type blockUse uint8

const (
	useRX blockUse = iota
	useTX
	useLease
	useStaticRing
)

type mrBlock struct {
	ID  BlockID
	gen uint32
}

type blockView struct {
	Addr       uint64
	LKey, RKey uint32
	Bytes      []byte
}

type mrExtent struct {
	Block  mrBlock
	Length int // Valid payload in the block, including a short final extent.
}

type mrGrant struct {
	Extents [MaxExtentsPerGrant]mrExtent
	Count   int
}

type blockMeta struct {
	// One transition to zero owners recycles the block. The generation rejects
	// stale releases after reallocation; DMA keeps the block live on its own.
	state atomic.Uint64 // generation:32 | DMA references:16 | software references:16
	next  atomic.Uint32 // BlockID+1 in the per-class free stack; zero is the end.
	use   blockUse
}

type mrSlab struct {
	class                  int
	size                   int
	data                   []byte
	mr                     *MR
	meta                   []blockMeta
	deregistered, unmapped bool // only accessed during Close
}

type growthFailure struct{ err error }

// poolInterest coalesces waiters for one resource. Each failed fast path
// registers before rechecking. A publication wakes every parked or probing
// waiter in one generation. A probe finishing after that broadcast must not
// rearm itself: it already has a sticky notification to retry.
type poolInterest struct {
	state atomic.Uint64 // broadcast generation:32 | parked:1 | active probes:31
}

const parkedInterest = 1 << 31

func (w *poolInterest) begin() uint32 {
	return uint32(w.state.Add(1) >> 32)
}

func (w *poolInterest) finish(generation uint32, busy bool) {
	for {
		old := w.state.Load()
		if uint32(old>>32) != generation {
			return
		}
		next := old - 1
		if busy {
			next |= parkedInterest
		}
		if w.state.CompareAndSwap(old, next) {
			return
		}
	}
}

func (w *poolInterest) interested() bool {
	return uint32(w.state.Load()) != 0
}

func (w *poolInterest) signal() bool {
	for {
		old := w.state.Load()
		if uint32(old) == 0 {
			return false
		}
		if w.state.CompareAndSwap(old, (old+generationUnit)&0xffffffff00000000) {
			return true
		}
	}
}

type mrClass struct {
	// The high word versions the head so a concurrent pop/push of the same
	// block cannot make a stale CAS detach somebody else's chain.
	free      atomic.Uint64
	interest  poolInterest
	requested atomic.Bool
	failure   atomic.Pointer[growthFailure]
}

// mrBlockCache is private to one poller. Use it for 4 KiB receive slots;
// lease extents stay globally available for splitting. Flush on poller exit.
type mrBlockCache struct {
	ids [cacheBatch]BlockID
	n   int
}

type mrPool struct {
	backend   VerbsBackend
	pd        *PD
	stats     *stats
	notify    func() // nonblocking, sticky broadcast to pollers with pending allocations
	sizes     [numClasses]int
	slabSize  int
	maxPinned int64
	classes   [numClasses]mrClass
	slabs     [maxSlabs]atomic.Pointer[mrSlab]
	nSlabs    int // prewarm and then the single growth worker own this field

	leaseInterest poolInterest // may borrow from any remotely writable block class
	gateInterest  poolInterest
	grantState    atomic.Uint32 // idle, held, or held with waiters
	gate          sync.RWMutex  // excludes new owners during Close
	closed        bool
	growth        chan int
	stop          chan struct{}
	done          chan struct{}
}

func newMRPool(cfg Config, pd *PD, s *stats, notify func()) (*mrPool, error) {
	if pd == nil || cfg.Backend == nil || s == nil {
		return nil, errors.New("invalid MR pool configuration")
	}
	if err := cfg.validatePoolGeometry(); err != nil {
		return nil, err
	}
	sizes := [numClasses]int{recvBlockSize, 64 << 10, 256 << 10, 1 << 20}
	if cfg.WriteTargetMode == WriteTargetStaticRing {
		sizes[classRing] = cfg.StaticRingSize
	}
	p := &mrPool{
		backend: cfg.Backend, pd: pd, stats: s, notify: notify, sizes: sizes, slabSize: cfg.SlabSize, maxPinned: cfg.MaxPinnedMemory,
		growth: make(chan int, numClasses), stop: make(chan struct{}), done: make(chan struct{}),
	}
	if err := p.grow(class4K); err != nil {
		return nil, err
	}
	var recovered <-chan struct{}
	var unsubscribe func()
	if f, ok := p.backend.(interface {
		subscribePoolRecovery() (<-chan struct{}, func())
	}); ok {
		recovered, unsubscribe = f.subscribePoolRecovery()
	}
	go p.growOnDemand(recovered, unsubscribe)
	return p, nil
}

func (p *mrPool) grow(class int) error {
	if p.nSlabs == len(p.slabs) || uint64(p.slabSize) > uint64(p.maxPinned)-p.stats.PinnedBytes.Load() {
		return ErrPoolBusy
	}
	data, err := unix.Mmap(-1, 0, p.slabSize, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		return err
	}
	access := AccessLocalWrite
	if class != class4K {
		access |= AccessRemoteWrite
	}
	mr, err := registerMappedSlab(p.backend, p.pd, data, access)
	if err != nil {
		return errors.Join(err, unix.Munmap(data))
	}
	size := p.sizes[class]
	slab := &mrSlab{class: class, size: size, data: data, mr: mr, meta: make([]blockMeta, len(data)/size)}
	base := BlockID(class)<<29 | BlockID(p.nSlabs)<<20
	for i := 1; i < len(slab.meta); i++ {
		slab.meta[i-1].next.Store(uint32(base) + uint32(i) + 1)
	}
	p.slabs[p.nSlabs].Store(slab)
	p.nSlabs++
	p.stats.PinnedBytes.Add(uint64(p.slabSize))
	p.stats.SlabsAllocated.Add(1)
	p.pushChain(class, base, base+BlockID(len(slab.meta)-1))
	return nil
}

func (p *mrPool) wake() {
	if p.notify != nil {
		p.notify()
	}
}

// A slot/ring request waits on its own class; a lease can use all three
// remotely writable block classes. One publication notifies both groups.
func (p *mrPool) signalClass(class int) {
	needed := p.classes[class].interest.signal()
	if class >= class64K && class <= class1M {
		needed = p.leaseInterest.signal() || needed
	}
	if needed {
		p.wake()
	}
}

func (p *mrPool) growOnDemand(recovered <-chan struct{}, unsubscribe func()) {
	defer close(p.done)
	if unsubscribe != nil {
		defer unsubscribe()
	}
	for {
		// Prefer shutdown over queued growth or fault recovery.
		select {
		case <-p.stop:
			return
		default:
		}
		select {
		case <-p.stop:
			return
		case <-recovered:
			if p.leaseInterest.signal() {
				p.wake()
			}
		case class := <-p.growth:
			// If work and shutdown are both ready, skip registration.
			select {
			case <-p.stop:
				return
			default:
			}
			err := p.grow(class)
			if err != nil && !errors.Is(err, ErrPoolBusy) {
				p.classes[class].failure.Store(&growthFailure{err})
			}
			p.classes[class].requested.Store(false)
			p.signalClass(class)
		}
	}
}

// requestGrowth queues at most one outstanding demand per class. The channel
// holds every class, so a poller never waits for mmap or MR registration.
func (p *mrPool) requestGrowth(class int) (pending bool, err error) {
	c := &p.classes[class]
	if f := c.failure.Swap(nil); f != nil {
		return false, f.err
	}
	if c.requested.Load() {
		return true, ErrPoolBusy
	}
	if p.stats.PinnedBytes.Load()+uint64(p.slabSize) > uint64(p.maxPinned) ||
		p.slabs[len(p.slabs)-1].Load() != nil {
		return false, ErrPoolBusy
	}
	if c.requested.CompareAndSwap(false, true) {
		p.growth <- class
	}
	return true, ErrPoolBusy
}

func (p *mrPool) slabFor(id BlockID) *mrSlab { return p.slabs[(id>>20)&511].Load() }
func (p *mrPool) meta(id BlockID) *blockMeta { return &p.slabFor(id).meta[id&blockIndexMask] }

func (p *mrPool) checkedSlab(id BlockID) *mrSlab {
	s := p.slabFor(id)
	if s == nil || s.class != int(id>>29) || int(id&blockIndexMask) >= len(s.meta) {
		return nil
	}
	return s
}

// lookup is lock-free. Its caller must own the block (or an in-flight DMA
// reference) until it finishes using the returned mapping.
func (p *mrPool) lookup(id BlockID) (blockView, bool) {
	s := p.checkedSlab(id)
	i := int(id & blockIndexMask)
	if s == nil || uint32(s.meta[i].state.Load()) == 0 {
		return blockView{}, false
	}
	offset := i * s.size
	end := offset + s.size
	return blockView{Addr: s.mr.Addr + uint64(offset), LKey: s.mr.LKey, RKey: s.mr.RKey, Bytes: s.data[offset:end:end]}, true
}

func (p *mrPool) pushChain(class int, first, last BlockID) {
	head := &p.classes[class].free
	tail := p.meta(last)
	for {
		old := head.Load()
		tail.next.Store(uint32(old))
		if head.CompareAndSwap(old, (old+generationUnit)&0xffffffff00000000|uint64(first+1)) {
			return
		}
	}
}

func (p *mrPool) returnBatch(ids []BlockID) {
	if len(ids) == 0 {
		return
	}
	for i := 1; i < len(ids); i++ {
		p.meta(ids[i-1]).next.Store(uint32(ids[i] + 1))
	}
	p.pushChain(int(ids[0]>>29), ids[0], ids[len(ids)-1])
}

func (p *mrPool) takeBatch(class int, ids []BlockID) int {
	head := &p.classes[class].free
	for {
		old := head.Load()
		next := uint32(old)
		if next == 0 {
			return 0
		}
		n := 0
		for next != 0 && n < len(ids) {
			id := BlockID(next - 1)
			ids[n] = id
			next = p.meta(id).next.Load()
			n++
		}
		if head.CompareAndSwap(old, (old+generationUnit)&0xffffffff00000000|uint64(next)) {
			return n
		}
	}
}

func (p *mrPool) counter(use blockUse) *atomic.Uint64 {
	switch use {
	case useRX:
		return &p.stats.RXSlotsInUse
	case useTX:
		return &p.stats.TXSlotsInUse
	case useLease:
		return &p.stats.LeaseBlocksInUse
	default:
		return &p.stats.StaticRingsInUse
	}
}

func (p *mrPool) own(id BlockID, use blockUse) mrBlock {
	m := p.meta(id)
	m.use = use
	// The free-list pop grants exclusive ownership. Keep generation zero for
	// an empty inline descriptor, including after a full generation wrap.
	gen := uint32(m.state.Load()>>32) + 1
	if gen == 0 {
		gen = 1
	}
	m.state.Store(uint64(gen)<<32 | 1)
	p.counter(use).Add(1)
	return mrBlock{ID: id, gen: gen}
}

func (p *mrPool) dataClass(n int) int {
	for c := class4K; c <= class1M; c++ {
		if n <= p.sizes[c] {
			return c
		}
	}
	return class1M
}

func (p *mrPool) enter() bool {
	if p.gate.TryRLock() {
		return true
	}
	ticket := p.gateInterest.begin()
	entered := p.gate.TryRLock()
	p.gateInterest.finish(ticket, !entered)
	return entered
}

// refill rechecks after registering, including when an MR registration
// completes or fails concurrently with the original empty-stack lookup.
func (p *mrPool) refill(class int, ids []BlockID) (int, error) {
	w := &p.classes[class].interest
	ticket := w.begin()
	n := p.takeBatch(class, ids)
	var err error
	if n == 0 {
		_, err = p.requestGrowth(class)
	}
	w.finish(ticket, errors.Is(err, ErrPoolBusy))
	return n, err
}

func (p *mrPool) tryAllocBlock(n int, use blockUse) (mrBlock, error) {
	if n <= 0 || use > useStaticRing || use == useRX && n > p.sizes[class4K] || use == useTX && n > p.sizes[class1M] ||
		use == useLease || use == useStaticRing && n != p.sizes[classRing] {
		return mrBlock{}, errors.New("invalid MR block request")
	}
	if !p.enter() {
		return mrBlock{}, ErrPoolBusy
	}
	defer p.gate.RUnlock()
	if p.closed {
		return mrBlock{}, errMRPoolClosed
	}
	class := p.dataClass(n)
	if use == useStaticRing {
		class = classRing
	}
	var ids [1]BlockID
	if p.takeBatch(class, ids[:]) == 0 {
		if class >= class64K && class <= class1M {
			// A partially assembled grant may own the last free block.
			// Register as a waiter or recheck after its commit/rollback.
			if !p.beginGrant() {
				return mrBlock{}, ErrPoolBusy
			}
			defer p.endGrant()
		}
		if _, err := p.refill(class, ids[:]); err != nil {
			return mrBlock{}, err
		}
	}
	return p.own(ids[0], use), nil
}

func (p *mrPool) tryAllocRX(c *mrBlockCache) (mrBlock, error) {
	if !p.enter() {
		return mrBlock{}, ErrPoolBusy
	}
	defer p.gate.RUnlock()
	if p.closed {
		return mrBlock{}, errMRPoolClosed
	}
	if c.n == 0 {
		c.n = p.takeBatch(class4K, c.ids[:])
		if c.n == 0 {
			var err error
			c.n, err = p.refill(class4K, c.ids[:])
			if err != nil {
				return mrBlock{}, err
			}
		}
	}
	c.n--
	return p.own(c.ids[c.n], useRX), nil
}

func (p *mrPool) flushCache(c *mrBlockCache) {
	if c.n != 0 {
		p.returnBatch(c.ids[:c.n])
		c.n = 0
		p.signalClass(class4K)
	}
}

// TryAllocExtents transfers one software reference per extent on success.
// The fixed-size result and all rollback paths are allocation-free. Empty
// classes grow on a control goroutine. The caller can retry on a pool wake.
func (p *mrPool) TryAllocExtents(reqBytes int) (mrGrant, error) {
	if reqBytes <= 0 || reqBytes > MaxExtentsPerGrant*p.sizes[class1M] {
		return mrGrant{}, fmt.Errorf("invalid lease size %d", reqBytes)
	}
	if !p.enter() {
		return mrGrant{}, ErrPoolBusy
	}
	defer p.gate.RUnlock()
	if p.closed {
		return mrGrant{}, errMRPoolClosed
	}

	if !p.beginGrant() {
		return mrGrant{}, ErrPoolBusy
	}
	defer p.endGrant()
	g, err := p.tryGrant(reqBytes, false)
	if !errors.Is(err, ErrPoolBusy) {
		return g, err
	}
	ticket := p.leaseInterest.begin()
	g, err = p.tryGrant(reqBytes, true)
	p.leaseInterest.finish(ticket, errors.Is(err, ErrPoolBusy))
	return g, err
}

func (p *mrPool) tryGrant(reqBytes int, allowGrowth bool) (mrGrant, error) {
	if f, ok := p.backend.(interface{ PoolFull() bool }); ok && f.PoolFull() {
		return mrGrant{}, ErrPoolBusy
	}
	var g mrGrant
	remaining := reqBytes
	degraded := false
	var err error
	for remaining > 0 && g.Count < len(g.Extents) {
		var e mrExtent
		var smaller bool
		e, smaller, err = p.takeExtent(remaining, allowGrowth)
		if err != nil {
			break
		}
		degraded = degraded || smaller
		g.Extents[g.Count] = e
		g.Count++
		remaining -= e.Length
	}
	if remaining != 0 {
		for _, prior := range g.Extents[:g.Count] {
			p.drop(prior.Block, false, nil, false)
		}
		if err == nil {
			err = ErrPoolBusy
		}
		return mrGrant{}, err
	}
	if degraded {
		p.stats.LeaseDegraded.Add(1)
	}
	return g, nil
}

// beginGrant serializes multi-block reservations without waiting. A contender
// marks the transaction so its owner wakes pending requests after the grant
// has either committed or returned every block. An uncontended allocation
// failure needs no wake: retrying it would spin on an exhausted pool.
func (p *mrPool) beginGrant() bool {
	for {
		switch p.grantState.Load() {
		case 0:
			if p.grantState.CompareAndSwap(0, 1) {
				return true
			}
		case 1:
			if p.grantState.CompareAndSwap(1, 2) {
				return false
			}
		default:
			return false
		}
	}
}

func (p *mrPool) endGrant() {
	if p.grantState.Swap(0) == 2 {
		p.wake()
	}
}

// takeExtent prefers one right-sized block. If another slab fits, let the
// control path register it. At the limit, choose the smallest available
// whole block before splitting; this preserves the 16-entry grant budget.
func (p *mrPool) takeExtent(remaining int, allowGrowth bool) (mrExtent, bool, error) {
	preferred := p.dataClass(remaining)
	if preferred < class64K {
		preferred = class64K // Receive slots lack REMOTE_WRITE.
	}
	var ids [1]BlockID
	chosen := preferred
	if p.takeBatch(chosen, ids[:]) == 0 {
		if !allowGrowth {
			return mrExtent{}, false, ErrPoolBusy
		}
		pending, err := p.requestGrowth(chosen)
		if pending || !errors.Is(err, ErrPoolBusy) {
			return mrExtent{}, false, err
		}
		for chosen = preferred + 1; chosen <= class1M; chosen++ {
			if p.takeBatch(chosen, ids[:]) != 0 {
				break
			}
		}
		if chosen > class1M {
			for chosen = preferred - 1; chosen >= class64K; chosen-- {
				if p.takeBatch(chosen, ids[:]) != 0 {
					break
				}
			}
			if chosen < class64K {
				return mrExtent{}, false, ErrPoolBusy
			}
		}
	}
	n := p.sizes[chosen]
	if n > remaining {
		n = remaining
	}
	return mrExtent{Block: p.own(ids[0], useLease), Length: n}, chosen < preferred, nil
}

func (p *mrPool) retain(b mrBlock) bool   { return p.add(b, false) }
func (p *mrPool) startDMA(b mrBlock) bool { return p.add(b, true) }

// A CQE or rxSegment transfers an existing reference for its BlockID. The
// sender must keep that reference live until the recipient takes ownership.
// A naked ID kept past final release cannot identify the previous allocation.
// Snapshot its generation once so even a contended CAS cannot cross reuse.
func (p *mrPool) blockByID(id BlockID) (mrBlock, bool) {
	s := p.checkedSlab(id)
	if s == nil {
		return mrBlock{}, false
	}
	state := s.meta[id&blockIndexMask].state.Load()
	return mrBlock{ID: id, gen: uint32(state >> 32)}, uint32(state) != 0
}

func (p *mrPool) retainID(id BlockID) bool {
	b, ok := p.blockByID(id)
	return ok && p.retain(b)
}

func (p *mrPool) startDMAID(id BlockID) bool {
	b, ok := p.blockByID(id)
	return ok && p.startDMA(b)
}

func (p *mrPool) releaseID(id BlockID) bool {
	b, ok := p.blockByID(id)
	return ok && p.release(b)
}

func (p *mrPool) finishDMAID(id BlockID) bool {
	b, ok := p.blockByID(id)
	return ok && p.finishDMA(b)
}

func (p *mrPool) releaseRXID(id BlockID, cache *mrBlockCache) bool {
	b, ok := p.blockByID(id)
	return ok && p.releaseRX(b, cache)
}

func (p *mrPool) add(b mrBlock, dma bool) bool {
	m := p.meta(b.ID)
	for {
		old := m.state.Load()
		if uint32(old>>32) != b.gen || uint16(old) == 0 {
			return false
		}
		delta := uint64(1)
		n := uint16(old)
		if dma {
			delta = dmaUnit
			n = uint16(old >> 16)
		}
		if n == 0xffff {
			return false
		}
		if m.state.CompareAndSwap(old, old+delta) {
			return true
		}
	}
}

func (p *mrPool) release(b mrBlock) bool                    { return p.drop(b, false, nil, true) }
func (p *mrPool) finishDMA(b mrBlock) bool                  { return p.drop(b, true, nil, true) }
func (p *mrPool) releaseRX(b mrBlock, c *mrBlockCache) bool { return p.drop(b, false, c, true) }

func (p *mrPool) drop(b mrBlock, dma bool, c *mrBlockCache, notify bool) bool {
	m := p.meta(b.ID)
	for {
		old := m.state.Load()
		delta := uint64(1)
		n := uint16(old)
		if dma {
			delta = dmaUnit
			n = uint16(old >> 16)
		}
		if uint32(old>>32) != b.gen || n == 0 {
			return false
		}
		next := old - delta
		if !m.state.CompareAndSwap(old, next) {
			continue
		}
		if uint32(next) == 0 {
			counter := p.counter(m.use)
			class := int(b.ID >> 29)
			global := true
			// Keep a return globally reachable across a receiver's first empty
			// pop and its registration, even if no waiter is visible yet.
			if c != nil && class == class4K && uint32(p.classes[class].free.Load()) != 0 && !p.classes[class].interest.interested() {
				global = c.n == len(c.ids)
				if global {
					p.returnBatch(c.ids[:])
					c.n = 0
				}
				c.ids[c.n] = b.ID
				c.n++
			} else {
				p.pushChain(class, b.ID, b.ID)
			}
			counter.Add(^uint64(0))
			if notify && global {
				p.signalClass(class)
			}
		}
		return true
	}
}

var errMRPoolClosed = errors.New("MR pool closed")

// Close refuses to unmap live blocks. Deregistration failures retain the
// mapping for a later retry; a deregistered MR is never deregistered twice.
func (p *mrPool) Close() error {
	p.gate.Lock()
	defer func() {
		// Closure is a terminal result for every outstanding demand, even
		// if there will never be another block return or growth completion.
		needed := false
		if p.closed {
			needed = p.leaseInterest.signal()
			for i := range p.classes {
				needed = p.classes[i].interest.signal() || needed
			}
		}
		p.gate.Unlock()
		if p.gateInterest.signal() || needed {
			p.wake()
		}
	}()
	if !p.closed {
		s := p.stats.snapshot()
		if s.RXSlotsInUse|s.TXSlotsInUse|s.LeaseBlocksInUse|s.StaticRingsInUse != 0 {
			return ErrPoolBusy
		}
		p.closed = true
		close(p.stop)
		<-p.done
	}
	var failure error
	for i := 0; i < p.nSlabs; i++ {
		s := p.slabs[i].Load()
		if !s.deregistered {
			if err := p.backend.DeregisterMR(s.mr); err != nil {
				failure = errors.Join(failure, err)
				continue
			}
			s.deregistered = true
		}
		if !s.unmapped {
			if err := unix.Munmap(s.data); err != nil {
				failure = errors.Join(failure, err)
				continue
			}
			s.unmapped = true
			p.stats.PinnedBytes.Add(^uint64(len(s.data) - 1))
		}
	}
	return failure
}
