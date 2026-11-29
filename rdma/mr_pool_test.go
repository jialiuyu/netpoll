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
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type poolTestBackend struct {
	*FakeVerbs
	mu               sync.Mutex
	access           []AccessFlags
	failRegistration atomic.Bool
	wait             chan struct{}
	entered          chan struct{}
}

func (b *poolTestBackend) RegisterMR(pd *PD, data []byte, flags AccessFlags) (*MR, error) {
	b.mu.Lock()
	b.access = append(b.access, flags)
	b.mu.Unlock()
	if flags&AccessRemoteWrite != 0 && b.wait != nil {
		select {
		case b.entered <- struct{}{}:
		default:
		}
		<-b.wait
	}
	if b.failRegistration.Swap(false) {
		return nil, errTestRegister
	}
	return b.FakeVerbs.RegisterMR(pd, data, flags)
}

var errTestRegister = errors.New("test registration failure")

func openPool(t *testing.T, b *poolTestBackend, slabs int, ring bool) (*mrPool, chan struct{}) {
	t.Helper()
	dev, err := b.OpenDevice("")
	if err != nil {
		t.Fatal(err)
	}
	pd, err := b.AllocPD(dev)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Backend: b, SlabSize: 2 << 20, MaxPinnedMemory: int64(slabs) * (2 << 20), StaticRingSize: 2 << 20}
	if ring {
		cfg.WriteTargetMode = WriteTargetStaticRing
	}
	wake := make(chan struct{}, 1)
	p, err := newMRPool(cfg, pd, new(stats), func() {
		select {
		case wake <- struct{}{}:
		default:
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		s := p.stats.snapshot()
		if s.RXSlotsInUse|s.TXSlotsInUse|s.LeaseBlocksInUse|s.StaticRingsInUse != 0 {
			t.Errorf("leaked MR blocks: %+v", s)
		}
		if err := p.Close(); err != nil {
			t.Error(err)
		}
		if got := p.stats.PinnedBytes.Load(); got != 0 {
			t.Errorf("pinned after Close: %d", got)
		}
		if err := b.DeallocPD(pd); err != nil {
			t.Error(err)
		}
		if err := b.CloseDevice(dev); err != nil {
			t.Error(err)
		}
	})
	return p, wake
}

func waitBlock(t *testing.T, p *mrPool, wake chan struct{}, size int, use blockUse) mrBlock {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		b, err := p.tryAllocBlock(size, use)
		if err == nil {
			return b
		}
		if !errors.Is(err, ErrPoolBusy) {
			t.Fatal(err)
		}
		select {
		case <-wake:
		case <-deadline:
			t.Fatalf("waiting for %d-byte block", size)
		}
	}
}

func TestMRPoolConstructorGeometry(t *testing.T) {
	b := NewFakeVerbs()
	dev, err := b.OpenDevice("")
	if err != nil {
		t.Fatal(err)
	}
	pd, err := b.AllocPD(dev)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.DeallocPD(pd); err != nil {
			t.Error(err)
		}
		if err := b.CloseDevice(dev); err != nil {
			t.Error(err)
		}
	})
	for _, tc := range []struct {
		name       string
		slab, ring int
		budget     int64
		valid      bool
	}{
		{"eight GiB budget", 16 << 20, 64 << 10, 8 << 30, true},
		{"above index capacity", 1 << 20, 64 << 10, 512<<20 + 1, false},
		{"non-power-of-two ring", 3 << 20, 192 << 10, 3 << 20, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{Backend: b, SlabSize: tc.slab, MaxPinnedMemory: tc.budget, WriteTargetMode: WriteTargetStaticRing, StaticRingSize: tc.ring}
			s := new(stats)
			p, err := newMRPool(cfg, pd, s, nil)
			if p != nil {
				if err := p.Close(); err != nil {
					t.Error(err)
				}
			}
			if (err == nil) != tc.valid {
				t.Errorf("newMRPool: %v", err)
			}
			ss := s.snapshot()
			if ss.RXSlotsInUse|ss.TXSlotsInUse|ss.LeaseBlocksInUse|ss.StaticRingsInUse|ss.PinnedBytes != 0 {
				t.Fatalf("live pool resources: %+v", ss)
			}
		})
	}
}

func TestMRPoolClassesAndLookup(t *testing.T) {
	b := &poolTestBackend{FakeVerbs: NewFakeVerbs()}
	p, wake := openPool(t, b, 5, true)
	if got := p.stats.SlabsAllocated.Load(); got != 1 {
		t.Fatalf("prewarm allocated %d slabs", got)
	}
	for i, tc := range []struct {
		n, cap int
		role   blockUse
	}{
		{4000, 4096, useRX}, {4097, 64 << 10, useTX}, {200 << 10, 256 << 10, useTX}, {900 << 10, 1 << 20, useTX}, {2 << 20, 2 << 20, useStaticRing},
	} {
		h := waitBlock(t, p, wake, tc.n, tc.role)
		v, ok := p.lookup(h.ID)
		if !ok || int(h.ID>>29) != i || cap(v.Bytes) != tc.cap || len(v.Bytes) != tc.cap || v.Addr == 0 || v.LKey == 0 {
			t.Fatalf("class %d: id %08x, addr %#x, block bytes %d", i, h.ID, v.Addr, len(v.Bytes))
		}
		if h.ID != BlockID(i)<<29|BlockID(i)<<20|(h.ID&0xfffff) {
			t.Fatal("wrong slab index", h.ID)
		}
		v.Bytes[0] = byte(i + 1)
		again, _ := p.lookup(h.ID)
		if again.Bytes[0] != byte(i+1) {
			t.Fatal("lookup copied block")
		}
		for _, bad := range []BlockID{h.ID ^ (1 << 29), h.ID | 0xfffff, BlockID(0xffffffff)} {
			if _, ok := p.lookup(bad); ok {
				t.Fatalf("invalid id %08x", bad)
			}
		}
		if !p.release(h) {
			t.Fatal("release")
		}
	}
	if got := p.stats.PinnedBytes.Load(); got != 10<<20 {
		t.Fatal(got)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.access) != 5 {
		t.Fatal("expected one registration per slab", b.access)
	}
	for i, flags := range b.access {
		want := AccessLocalWrite
		if i > 0 {
			want |= AccessRemoteWrite
		}
		if flags != want {
			t.Fatalf("class %d flags %v", i, flags)
		}
	}
}

func TestMRPoolLeaseDegradeAndRollback(t *testing.T) {
	for _, small := range []int{256 << 10, 64 << 10} {
		t.Run(map[int]string{64 << 10: "64KiB", 256 << 10: "256KiB"}[small], func(t *testing.T) {
			b := &poolTestBackend{FakeVerbs: NewFakeVerbs()}
			p, w := openPool(t, b, 3, false)
			// Commit each class to a slab, then hold both 1 MiB blocks.
			tmp := waitBlock(t, p, w, small, useTX)
			p.release(tmp)
			a := waitBlock(t, p, w, 1<<20, useTX)
			defer p.release(a)
			c := waitBlock(t, p, w, 1<<20, useTX)
			defer p.release(c)
			b.SetPoolFull(true)
			if _, err := p.TryAllocExtents(1 << 20); !errors.Is(err, ErrPoolBusy) {
				t.Fatal(err)
			}
			b.SetPoolFull(false)
			g, err := p.TryAllocExtents((1 << 20) - 7)
			if err != nil || g.Count != (1<<20)/small {
				t.Fatalf("grant count=%d err=%v", g.Count, err)
			}
			for i, e := range g.Extents[:g.Count] {
				want := small
				if i == g.Count-1 {
					want -= 7
				}
				if e.Length != want {
					t.Errorf("extent %d length %d, want %d", i, e.Length, want)
				}
			}
			if _, err = p.TryAllocExtents((2 << 20) + 1); !errors.Is(err, ErrPoolBusy) {
				t.Fatal(err)
			}
			if got := p.stats.LeaseBlocksInUse.Load(); got != uint64(g.Count) {
				t.Fatalf("partial grant leaked %d blocks", got-uint64(g.Count))
			}
			for _, e := range g.Extents[:g.Count] {
				p.release(e.Block)
			}
			g, err = p.TryAllocExtents(1 << 20)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range g.Extents[:g.Count] {
				p.release(e.Block)
			}
			if p.stats.LeaseDegraded.Load() != 2 {
				t.Fatal("degraded grant counter")
			}
		})
	}
}

func TestMRPoolOwnershipAndCache(t *testing.T) {
	p, w := openPool(t, &poolTestBackend{FakeVerbs: NewFakeVerbs()}, 2, false)
	var cache mrBlockCache
	first, err := p.tryAllocRX(&cache)
	if err != nil {
		t.Fatal(err)
	}
	if cache.n != 15 {
		t.Fatalf("cache after refill = %d", cache.n)
	}
	if !p.retain(first) || !p.startDMA(first) {
		t.Fatal("failed to acquire ownership")
	}
	if err := p.Close(); !errors.Is(err, ErrPoolBusy) {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for _, f := range []func(mrBlock) bool{p.release, p.release, p.finishDMA} {
		wg.Add(1)
		go func(f func(mrBlock) bool) {
			defer wg.Done()
			if !f(first) {
				t.Error("valid release rejected")
			}
		}(f)
	}
	wg.Wait()
	if p.stats.RXSlotsInUse.Load() != 0 {
		t.Fatal("still owned")
	}
	p.flushCache(&cache)
	var held []mrBlock
	for i := 0; i < 512; i++ {
		held = append(held, waitBlock(t, p, w, 4096, useRX))
	}
	for _, h := range held {
		if h.ID == first.ID && h.gen == first.gen {
			t.Fatal("generation reused")
		}
	}
	if p.release(first) || p.finishDMA(first) || p.retain(first) {
		t.Fatal("stale handle affected next user")
	}
	for _, h := range held {
		p.releaseRX(h, &cache)
	}
	p.flushCache(&cache)
	if p.stats.SlabsAllocated.Load() != 1 {
		t.Fatal("cached blocks lost")
	}
	if _, err := p.tryAllocBlock(2<<20, useStaticRing); err == nil {
		t.Fatal("StaticRing enabled in lease mode")
	}
}

func TestMRPoolRegistrationIsOffPoller(t *testing.T) {
	b := &poolTestBackend{FakeVerbs: NewFakeVerbs(), wait: make(chan struct{}), entered: make(chan struct{}, 1)}
	p, w := openPool(t, b, 2, false)
	var closeOnce sync.Once
	unblock := func() { closeOnce.Do(func() { close(b.wait) }) }
	defer unblock()
	if _, err := p.TryAllocExtents(1 << 20); !errors.Is(err, ErrPoolBusy) {
		t.Fatalf("first demand: %v", err)
	}
	select {
	case <-b.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("no demand growth")
	}
	if _, err := p.TryAllocExtents(1 << 20); !errors.Is(err, ErrPoolBusy) {
		t.Fatal(err)
	}
	h := waitBlock(t, p, w, 4096, useRX)
	p.release(h)
	unblock()
	m := waitBlock(t, p, w, 1<<20, useTX)
	p.release(m)
	if p.stats.SlabsAllocated.Load() != 2 {
		t.Fatal("duplicate growth")
	}
}

func TestMRPoolRetryRegistration(t *testing.T) {
	b := &poolTestBackend{FakeVerbs: NewFakeVerbs()}
	p, w := openPool(t, b, 2, false)
	b.failRegistration.Store(true)
	if _, err := p.TryAllocExtents(100); !errors.Is(err, ErrPoolBusy) {
		t.Fatal(err)
	}
	select {
	case <-w:
	case <-time.After(3 * time.Second):
		t.Fatal("no failure wakeup")
	}
	if _, err := p.TryAllocExtents(100); !errors.Is(err, errTestRegister) {
		t.Fatal("registration failure lost:", err)
	}
	if p.stats.PinnedBytes.Load() != 2<<20 {
		t.Fatal("failed growth charged memory")
	}
	h := waitBlock(t, p, w, 64<<10, useTX)
	p.release(h)
}

func TestMRPoolConcurrentAllocation(t *testing.T) {
	p, w := openPool(t, &poolTestBackend{FakeVerbs: NewFakeVerbs()}, 3, false)
	h := waitBlock(t, p, w, 256<<10, useTX)
	p.release(h)
	var seen sync.Map
	var wg sync.WaitGroup
	for worker := 0; worker < 32; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var cache mrBlockCache
			defer p.flushCache(&cache)
			for i := 0; i < 400; i++ {
				var h mrBlock
				var err error
				for {
					if i%2 == 0 {
						h, err = p.tryAllocRX(&cache)
					} else {
						h, err = p.tryAllocBlock(256<<10, useTX)
					}
					if err == nil {
						break
					}
					if !errors.Is(err, ErrPoolBusy) {
						t.Error(err)
						return
					}
					runtime.Gosched()
				}
				if _, dup := seen.LoadOrStore(h.ID, true); dup {
					t.Errorf("duplicate allocation: %x", h.ID)
				}
				v, _ := p.lookup(h.ID)
				v.Bytes[0]++
				seen.Delete(h.ID)
				if i%2 == 0 {
					p.releaseRX(h, &cache)
				} else {
					p.release(h)
				}
			}
		}()
	}
	wg.Wait()
	if got := p.stats.PinnedBytes.Load(); got > 6<<20 {
		t.Fatalf("exceeded budget: %d", got)
	}
}

func TestMRPoolMaximumGrant(t *testing.T) {
	p, wake := openPool(t, &poolTestBackend{FakeVerbs: NewFakeVerbs()}, 9, false)
	for _, n := range []int{0, -1, (16 << 20) + 1} {
		if _, err := p.TryAllocExtents(n); err == nil || errors.Is(err, ErrPoolBusy) {
			t.Fatalf("invalid demand %d: %v", n, err)
		}
	}
	deadline := time.After(5 * time.Second)
	for {
		g, err := p.TryAllocExtents((16 << 20) - 13)
		if errors.Is(err, ErrPoolBusy) {
			select {
			case <-wake:
				continue
			case <-deadline:
				t.Fatal("16 MiB demand did not grow across slabs")
			}
		}
		if err != nil {
			t.Fatal(err)
		}
		if g.Count != 16 {
			t.Fatalf("Max grant has %d extents", g.Count)
		}
		total := 0
		for _, e := range g.Extents[:g.Count] {
			total += e.Length
			p.release(e.Block)
		}
		if total != (16<<20)-13 {
			t.Fatalf("wrong total %d", total)
		}
		break
	}
}

func TestMRPoolPreferGrowthToDegrade(t *testing.T) {
	p, w := openPool(t, &poolTestBackend{FakeVerbs: NewFakeVerbs()}, 3, false)
	small := waitBlock(t, p, w, 256<<10, useTX)
	p.release(small)
	if g, err := p.TryAllocExtents(1 << 20); !errors.Is(err, ErrPoolBusy) {
		for _, e := range g.Extents[:g.Count] {
			p.release(e.Block)
		}
		t.Fatalf("must grow 1 MiB class before borrowing: count=%d, err=%v", g.Count, err)
	}
	h := waitBlock(t, p, w, 1<<20, useTX)
	p.release(h)
	g, err := p.TryAllocExtents(1 << 20)
	if err != nil || g.Count != 1 {
		t.Fatalf("wanted one extent, got %d (%v)", g.Count, err)
	}
	p.release(g.Extents[0].Block)
	if p.stats.LeaseDegraded.Load() != 0 {
		t.Fatal("unexpected degradation")
	}
}

func TestMRPoolTailFitsFinalGrantEntry(t *testing.T) {
	p, w := openPool(t, &poolTestBackend{FakeVerbs: NewFakeVerbs()}, 10, false)
	small := waitBlock(t, p, w, 64<<10, useTX)
	p.release(small)
	var warm [16]mrBlock
	for i := range warm {
		warm[i] = waitBlock(t, p, w, 1<<20, useTX)
	}
	for _, b := range warm {
		p.release(b)
	}
	g, err := p.TryAllocExtents((15 << 20) + (256 << 10))
	if err != nil || g.Count != 16 {
		t.Fatalf("available 1 MiB block fits final entry: count=%d err=%v", g.Count, err)
	}
	for _, e := range g.Extents[:g.Count] {
		p.release(e.Block)
	}
	if g.Extents[15].Length != 256<<10 {
		t.Fatal("invalid final extent length", g.Extents[15])
	}
}

func TestMRPoolRollbackWakesCompetingAllocations(t *testing.T) {
	p, w := openPool(t, &poolTestBackend{FakeVerbs: NewFakeVerbs()}, 2, false)
	a := waitBlock(t, p, w, 1<<20, useTX)
	defer p.release(a)
	// Pause the first grant after taking the remaining block. A second grant
	// and a TX allocation racing the rollback must both get another attempt.
	if !p.beginGrant() {
		t.Fatal("unexpected competing grant")
	}
	e, _, err := p.takeExtent(1<<20, true)
	if err != nil {
		t.Fatal(err)
	}
	for len(w) > 0 {
		<-w
	}
	if _, err := p.TryAllocExtents(1 << 20); !errors.Is(err, ErrPoolBusy) {
		t.Fatal(err)
	}
	if _, err := p.tryAllocBlock(1<<20, useTX); !errors.Is(err, ErrPoolBusy) {
		t.Fatal(err)
	}
	p.drop(e.Block, false, nil, false)
	p.endGrant()
	select {
	case <-w:
	default:
		t.Fatal("competitors never notified after rollback")
	}
	g, err := p.TryAllocExtents(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	p.release(g.Extents[0].Block)
}

func TestMRPoolWaitsForMatchingPublication(t *testing.T) {
	p, wake := openPool(t, &poolTestBackend{FakeVerbs: NewFakeVerbs()}, 2, false)
	tx := waitBlock(t, p, wake, 1<<20, useTX)
	tx2 := waitBlock(t, p, wake, 1<<20, useTX)
	defer p.release(tx2)
	cache := new(mrBlockCache)
	rx, err := p.tryAllocRX(cache)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.tryAllocBlock(1<<20, useTX); !errors.Is(err, ErrPoolBusy) {
		t.Fatal(err)
	}
	for len(wake) != 0 {
		<-wake
	}
	p.releaseRX(rx, cache)
	select {
	case <-wake:
		t.Error("private cache return notified pollers")
	default:
	}
	p.flushCache(cache)
	select {
	case <-wake:
		t.Error("RX publication consumed a TX wait")
	default:
	}
	p.release(tx)
	select {
	case <-wake:
	default:
		t.Error("missing TX publication notice")
	}
	tx = waitBlock(t, p, wake, 1<<20, useTX)
	p.release(tx)
	p.flushCache(cache)
	select {
	case <-wake:
		t.Error("global return with no remaining interest notified pollers")
	default:
	}
}

func TestMRPoolReceiveWaiterCanBorrowPrivateReturn(t *testing.T) {
	p, wake := openPool(t, &poolTestBackend{FakeVerbs: NewFakeVerbs()}, 1, false)
	var held []mrBlock
	for i := 0; i < 512; i++ {
		held = append(held, waitBlock(t, p, wake, 4096, useRX))
	}
	defer func() {
		for _, h := range held {
			p.release(h)
		}
	}()
	var donor, waiting mrBlockCache
	if _, err := p.tryAllocRX(&waiting); !errors.Is(err, ErrPoolBusy) {
		t.Fatal(err)
	}
	p.releaseRX(held[0], &donor)
	held = held[1:]
	select {
	case <-wake:
	default:
		t.Fatal("global shortage stranded return in donor cache")
	}
	h, err := p.tryAllocRX(&waiting)
	if err != nil {
		t.Fatal("waiting receiver could not allocate a returned slot:", err)
	}
	p.releaseRX(h, &waiting)
	p.flushCache(&waiting)
}

func TestMRPoolCloseDiscardsQueuedGrowth(t *testing.T) {
	// A worker already registering one slab may finish it. Once stop is
	// visible, it must discard every queued class before entering RegisterMR.
	for i := 0; i < 16; i++ {
		b := &poolTestBackend{FakeVerbs: NewFakeVerbs(), wait: make(chan struct{}), entered: make(chan struct{}, 1)}
		p, _ := openPool(t, b, 4, false)
		if _, err := p.tryAllocBlock(1<<20, useTX); !errors.Is(err, ErrPoolBusy) {
			t.Fatal(err)
		}
		<-b.entered
		if _, err := p.tryAllocBlock(64<<10, useTX); !errors.Is(err, ErrPoolBusy) {
			t.Fatal(err)
		}
		res := make(chan error, 1)
		go func() { res <- p.Close() }()
		<-p.stop
		close(b.wait)
		if err := <-res; err != nil {
			t.Fatal(err)
		}
		b.mu.Lock()
		calls := len(b.access)
		b.mu.Unlock()
		if calls != 2 {
			t.Fatalf("started %d unnecessary registrations after stop", calls-2)
		}
	}
}

func TestMRPoolInterestCoalescesConcurrentRechecks(t *testing.T) {
	var w poolInterest
	a, b := w.begin(), w.begin()
	w.finish(a, false)
	if !w.signal() {
		t.Fatal("publication missed the second active recheck")
	}
	for i := 0; i < 1000; i++ {
		if w.signal() {
			t.Fatal("one probe notified repeatedly")
		}
	}
	newProbe := w.begin()
	w.finish(newProbe, true)
	w.finish(b, false)
	if !w.signal() {
		t.Fatal("older successful probe erased newer registration")
	}
	if w.signal() {
		t.Fatal("recheck resurrected a registration already signaled")
	}

	a, b = w.begin(), w.begin()
	w.finish(a, true)
	w.finish(b, false)
	if !w.signal() || w.signal() {
		t.Fatal("concurrent success dropped or duplicated the parked request")
	}
}

func TestMRPoolPublicationRacesWaiter(t *testing.T) {
	p, w := openPool(t, &poolTestBackend{FakeVerbs: NewFakeVerbs()}, 2, false)
	held := waitBlock(t, p, w, 1<<20, useTX)
	defer p.release(held)
	h := waitBlock(t, p, w, 1<<20, useTX)
	type result struct {
		b   mrBlock
		err error
	}
	for i := 0; i < 300; i++ {
		ready := make(chan struct{})
		acquired := make(chan result, 1)
		go func() {
			close(ready)
			timer := time.NewTimer(3 * time.Second)
			defer timer.Stop()
			for {
				next, err := p.tryAllocBlock(1<<20, useTX)
				if !errors.Is(err, ErrPoolBusy) {
					acquired <- result{next, err}
					return
				}
				select {
				case <-w:
				case <-timer.C:
					acquired <- result{err: errors.New("publication lost")}
					return
				}
			}
		}()
		<-ready
		p.release(h)
		r := <-acquired
		if r.err != nil {
			t.Fatal(r.err)
		}
		h = r.b
	}
	p.release(h)
}

func TestMRPoolEmptyRXStackKeepsReturnedSlotReachable(t *testing.T) {
	p, wake := openPool(t, &poolTestBackend{FakeVerbs: NewFakeVerbs()}, 1, false)
	var held []mrBlock
	for i := 0; i < 512; i++ {
		held = append(held, waitBlock(t, p, wake, 4096, useRX))
	}
	defer func() {
		for _, h := range held {
			p.release(h)
		}
	}()
	// The receiver's first pop sees empty. A donor releases before the
	// receiver has registered. Its subsequent global recheck must see it.
	var ids [1]BlockID
	if n := p.takeBatch(class4K, ids[:]); n != 0 {
		t.Fatal(n)
	}
	var donor mrBlockCache
	p.releaseRX(held[0], &donor)
	held = held[1:]
	select {
	case <-wake:
		t.Fatal("notified without a registered waiter")
	default:
	}
	if n, err := p.refill(class4K, ids[:]); n != 1 || err != nil {
		t.Fatalf("recheck missed the returned slot: n=%d err=%v", n, err)
	}
	p.release(p.own(ids[0], useRX))
}

func TestMRPoolClosureWakesPending(t *testing.T) {
	p, w := openPool(t, &poolTestBackend{FakeVerbs: NewFakeVerbs()}, 1, false)
	if _, err := p.TryAllocExtents(1 << 20); !errors.Is(err, ErrPoolBusy) {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-w:
	default:
		t.Fatal("closed pool stranded a queued lease")
	}
	if _, err := p.TryAllocExtents(1 << 20); !errors.Is(err, errMRPoolClosed) {
		t.Fatal(err)
	}
}

func TestMRPoolLeaseWakesWhenInjectedPressureClears(t *testing.T) {
	b := &poolTestBackend{FakeVerbs: NewFakeVerbs()}
	p, wake := openPool(t, b, 2, false)
	h := waitBlock(t, p, wake, 64<<10, useTX)
	p.release(h)
	for len(wake) > 0 {
		<-wake
	}
	b.SetPoolFull(true)
	if _, err := p.TryAllocExtents(64 << 10); !errors.Is(err, ErrPoolBusy) {
		t.Fatal(err)
	}
	b.SetPoolFull(false)
	select {
	case <-wake:
	case <-time.After(time.Second):
		t.Fatal("clearing injected pool pressure stranded a pending lease")
	}
	g, err := p.TryAllocExtents(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range g.Extents[:g.Count] {
		p.release(e.Block)
	}
}
