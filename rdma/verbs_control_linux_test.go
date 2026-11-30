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

//go:build linux && rdma && cgo

package rdma

import (
	"errors"
	"testing"

	"golang.org/x/sys/unix"
)

// A QP flushed in INIT can leave a completion event on its channel even
// after DestroyQP. Check both stages of notification ownership before the CQ
// is destroyed. This test uses one real preposted receive and no peer.
func TestNativeUnreadEventPreventsCQDestruction(t *testing.T) {
	target := nativeTestTarget(t)
	b, err := DefaultVerbsBackend()
	verbsOK(t, err)
	d, err := b.OpenDevice(target.device)
	verbsOK(t, err)
	t.Cleanup(func() { verbsOK(t, b.CloseDevice(d)) })
	pd, err := b.AllocPD(d)
	verbsOK(t, err)
	t.Cleanup(func() { verbsOK(t, b.DeallocPD(pd)) })
	data, err := unix.Mmap(-1, 0, 4096, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	verbsOK(t, err)
	t.Cleanup(func() { verbsOK(t, unix.Munmap(data)) })
	mr, err := registerMappedSlab(b, pd, data, AccessLocalWrite)
	verbsOK(t, err)
	t.Cleanup(func() { verbsOK(t, b.DeregisterMR(mr)) })
	cq, err := b.CreateCQ(d, 8, 0)
	verbsOK(t, err)
	t.Cleanup(func() {
		n, err := b.DrainCompEvents(cq)
		verbsOK(t, err)
		verbsOK(t, b.AckCQEvents(cq, n))
		verbsOK(t, b.DestroyCQ(cq))
	})
	qp, err := b.CreateQP(pd, cq, 1, 1)
	verbsOK(t, err)
	t.Cleanup(func() {
		if qp != nil {
			verbsOK(t, b.DestroyQP(qp))
		}
	})
	verbsOK(t, b.ModifyQPToInit(qp, target.port))
	verbsOK(t, b.ReqNotifyCQ(cq))
	n, err := b.PostRecvBatch(qp, []RecvWRDesc{{WRID: 3, Local: SGE{Addr: mr.Addr, LKey: mr.LKey, Length: 4096}}})
	verbsOK(t, err)
	if n != 1 {
		t.Fatal("receive count", n)
	}
	verbsOK(t, b.ModifyQPToError(qp))
	fds := []unix.PollFd{{Fd: int32(cq.FD), Events: unix.POLLIN}}
	for {
		n, err = unix.Poll(fds, 3000)
		if err != unix.EINTR {
			break
		}
	}
	verbsOK(t, err)
	if n != 1 || fds[0].Revents&unix.POLLIN == 0 {
		t.Fatal("missing flush event", fds)
	}
	verbsOK(t, b.DestroyQP(qp))
	qp = nil
	if err = b.DestroyCQ(cq); !errors.Is(err, unix.EBUSY) {
		t.Fatalf("unread CQ event: %v", err)
	}
	n, err = b.DrainCompEvents(cq)
	verbsOK(t, err)
	if n != 1 {
		t.Fatal("drained event count", n)
	}
	if err = b.DestroyCQ(cq); !errors.Is(err, unix.EBUSY) {
		t.Fatalf("unacked CQ event: %v", err)
	}
	verbsOK(t, b.AckCQEvents(cq, n))
}

func TestNativeQPConfiguredInline(t *testing.T) {
	target := nativeTestTarget(t)
	backend, err := DefaultVerbsBackend()
	verbsOK(t, err)
	b := backend.(*nativeVerbs)
	d, err := b.OpenDevice(target.device)
	verbsOK(t, err)
	t.Cleanup(func() { verbsOK(t, b.CloseDevice(d)) })
	pd, err := b.AllocPD(d)
	verbsOK(t, err)
	t.Cleanup(func() { verbsOK(t, b.DeallocPD(pd)) })
	cq, err := b.CreateCQ(d, 16, 0)
	verbsOK(t, err)
	t.Cleanup(func() { verbsOK(t, b.DestroyCQ(cq)) })
	other, err := DefaultVerbsBackend()
	verbsOK(t, err)
	if _, err = other.QueryPort(d, target.port); !errors.Is(err, unix.EINVAL) {
		t.Fatalf("foreign device query: %v", err)
	}
	if _, err = other.CreateQP(pd, cq, 1, 1); !errors.Is(err, unix.EINVAL) {
		t.Fatalf("foreign PD/CQ: %v", err)
	}
	if err = other.DestroyCQ(cq); !errors.Is(err, unix.EINVAL) {
		t.Fatalf("foreign CQ destroy: %v", err)
	}
	if err = other.CloseDevice(d); !errors.Is(err, unix.EINVAL) {
		t.Fatalf("foreign device close: %v", err)
	}
	for _, limit := range []int{0, 512} {
		q, err := b.createQPWithInline(pd, cq, 2, 2, limit)
		verbsOK(t, err)
		if err = other.ModifyQPToError(q); !errors.Is(err, unix.EINVAL) {
			t.Fatalf("foreign QP modify: %v", err)
		}
		actual := q.inlineLimit(limit)
		if actual > limit || actual != q.nativeInlineLimit || actual != q.batch.inlineLimit {
			t.Errorf("requested inline %d: negotiated=%d QP=%d staging=%d", limit, actual, q.nativeInlineLimit, q.batch.inlineLimit)
		}
		t.Logf("requested inline=%d negotiated=%d", limit, actual)
		verbsOK(t, b.DestroyQP(q))
	}
}
