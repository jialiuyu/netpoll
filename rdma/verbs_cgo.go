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

//go:build linux && rdma

package rdma

// #cgo LDFLAGS: -libverbs -ldl
// #include <stdlib.h>
// #include "verbs_control_linux.h"
import "C"

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// Native object addresses identify asynchronous notifications. Resolve them to
// the original Go handle before acknowledging the event: destruction may
// finish and a provider may reuse the address immediately after the ack.
type nativeVerbs struct {
	mu  sync.Mutex
	qps map[unsafe.Pointer]*QP
	cqs map[unsafe.Pointer]*CQ
}

type Device struct {
	nativeDeviceState
	NumCompVectors, MaxCQE, MaxInlineData int
}

// PD is an opaque protection domain. Handles and capability fields are
// immutable to the caller throughout their lifetime.
type PD struct {
	nativePDState
	_ byte
} // Non-zero size gives each allocated handle a distinct address.

type (
	CQ struct {
		nativeCQState
		FD int
	} // FD is borrowed for polling. Only DrainCompEvents reads it.
	QP struct {
		nativeQPState
		Number uint32
	}
)

type MR struct {
	nativeMRState
	Addr       uint64
	LKey, RKey uint32
}

type nativeDeviceState struct {
	owner   *nativeVerbs
	life    sync.RWMutex // serializes close with device admission and sysfs/provider queries
	closing bool         // teardown can be retried after a provider error

	native   unsafe.Pointer // ibv_context
	name     string
	children int // PDs and CQs, protected by nativeVerbs.mu

	wake      [2]int
	asyncDone chan struct{}
	ready     chan struct{}
	eventMu   sync.Mutex
	events    []AsyncEvent
	asyncErr  error // published by closing asyncDone
}

// Cold verbs on a given object are serialized with its destruction. Posting
// and polling have separate single-owner lifetimes and never take this lock.
type nativeHandle struct {
	owner *nativeVerbs
	life  sync.Mutex
}
type nativePDState struct {
	nativeHandle
	native unsafe.Pointer
	dev    *Device
}
type nativeMRState struct {
	nativeHandle
	native unsafe.Pointer
}
type nativeCQState struct {
	nativeHandle
	native, nativeChannel unsafe.Pointer
	dev                   *Device
	batch                 *nativeCQBatch
}
type nativeQPState struct {
	nativeHandle
	native            unsafe.Pointer
	nativePort        uint8 // INIT precedes RTR; setup and teardown are joined by the owner
	nativeInlineLimit int
	batch             *nativeSendBatch
}

func (q *QP) inlineLimit(configured int) int {
	if q.native != nil && q.nativeInlineLimit < configured {
		return q.nativeInlineLimit
	}
	return configured
}

// DefaultVerbsBackend selects Linux libibverbs. Device discovery happens in OpenDevice.
func DefaultVerbsBackend() (VerbsBackend, error) {
	return &nativeVerbs{qps: make(map[unsafe.Pointer]*QP), cqs: make(map[unsafe.Pointer]*CQ)}, nil
}

func pointerError(err error) error {
	if err == nil {
		return syscall.EIO
	}
	return err
}

// Verbs command functions usually return a positive errno. Some provider
// implementations use -errno or -1 and set the thread-local errno instead.
func commandError(rc C.int, err error) error {
	switch {
	case rc == 0:
		return nil
	case rc == -1:
		return pointerError(err)
	case rc < 0:
		return syscall.Errno(-rc)
	default:
		return syscall.Errno(rc)
	}
}

func pollableFD(fd int) error {
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
	if err != nil {
		return err
	}
	if _, err = unix.FcntlInt(uintptr(fd), unix.F_SETFD, flags|unix.FD_CLOEXEC); err != nil {
		return err
	}
	return unix.SetNonblock(fd, true)
}

func (b *nativeVerbs) OpenDevice(name string) (*Device, error) {
	if strings.IndexByte(name, 0) >= 0 {
		return nil, syscall.EINVAL
	}
	nm := C.CString(name)
	defer C.free(unsafe.Pointer(nm))
	ctx, err := C.np_open_device(nm)
	if ctx == nil {
		return nil, pointerError(err)
	}
	var attr C.struct_ibv_device_attr
	rc, err := C.ibv_query_device(ctx, &attr)
	if err = commandError(rc, err); err != nil {
		C.ibv_close_device(ctx)
		return nil, err
	}
	fd := int(ctx.async_fd)
	if err = pollableFD(fd); err != nil {
		C.ibv_close_device(ctx)
		return nil, err
	}
	// max_inline_data is returned by create_qp, not query_device. The device
	// capability bounds our requested inline space; every QP then clamps it
	// to the provider's successful result before either peer advertises it.
	d := &Device{NumCompVectors: int(ctx.num_comp_vectors), MaxCQE: int(attr.max_cqe), MaxInlineData: recvBlockSize}
	d.owner = b
	d.native = unsafe.Pointer(ctx)
	d.name = C.GoString(C.ibv_get_device_name(ctx.device))
	if err = unix.Pipe2(d.wake[:], unix.O_NONBLOCK|unix.O_CLOEXEC); err != nil {
		C.ibv_close_device(ctx)
		return nil, err
	}
	d.asyncDone = make(chan struct{})
	d.ready = make(chan struct{}, 1)
	go func() {
		d.asyncErr = b.readAsync(d, ctx, fd)
		close(d.asyncDone)
	}()
	return d, nil
}

func (b *nativeVerbs) CloseDevice(d *Device) error {
	if d == nil || d.owner != b {
		return syscall.EINVAL
	}
	d.life.Lock()
	defer d.life.Unlock()
	if d.native == nil {
		return syscall.EINVAL
	}
	b.mu.Lock()
	busy := d.children != 0
	b.mu.Unlock()
	if busy {
		return syscall.EBUSY
	}
	d.closing = true
	// A context can only be closed after all QP/CQ destroys have returned.
	// They may have needed the async pump even after NextAsyncEvent canceled.
	for {
		_, err := unix.Write(d.wake[1], []byte{1})
		if err == unix.EINTR {
			continue
		}
		if err != nil && err != unix.EAGAIN {
			return err
		}
		break
	}
	// A final event may be consulting the handle maps. Join without b.mu.
	<-d.asyncDone
	rc, err := C.ibv_close_device((*C.struct_ibv_context)(d.native))
	if err = commandError(rc, err); err != nil {
		return err
	}
	d.native = nil
	return errors.Join(unix.Close(d.wake[0]), unix.Close(d.wake[1]))
}

func queryNativePort(d *Device, port uint8) (C.struct_ibv_port_attr, error) {
	var attr C.struct_ibv_port_attr
	if d == nil || d.native == nil || port == 0 {
		return attr, syscall.EINVAL
	}
	rc, err := C.np_query_port((*C.struct_ibv_context)(d.native), C.uint8_t(port), &attr)
	return attr, commandError(rc, err)
}

func (b *nativeVerbs) QueryPort(d *Device, port uint8) (PortAttr, error) {
	if d == nil || d.owner != b {
		return PortAttr{}, syscall.EINVAL
	}
	d.life.RLock()
	defer d.life.RUnlock()
	if d.closing {
		return PortAttr{}, syscall.EBADF
	}
	p, err := queryNativePort(d, port)
	if err != nil {
		return PortAttr{}, err
	}
	return PortAttr{Active: p.state == C.IBV_PORT_ACTIVE, ActiveMTU: uint8(p.active_mtu), LID: uint16(p.lid)}, nil
}

func (b *nativeVerbs) QueryGIDs(d *Device, port uint8) ([]GIDEntry, error) {
	if d == nil || d.owner != b {
		return nil, syscall.EINVAL
	}
	d.life.RLock()
	defer d.life.RUnlock()
	if d.closing {
		return nil, syscall.EBADF
	}
	p, err := queryNativePort(d, port)
	if err != nil {
		return nil, err
	}
	dir := filepath.Join("/sys/class/infiniband", d.name, "ports", strconv.Itoa(int(port)), "gid_attrs", "types")
	var gids []GIDEntry
	add := func(i int, gid [16]byte) error {
		if gid == ([16]byte{}) {
			return nil
		}
		typ, e := os.ReadFile(filepath.Join(dir, strconv.Itoa(i)))
		// Native IB and older kernels may omit this attribute. Such a GID
		// must never be auto-selected as RoCE v2.
		if e != nil && !errors.Is(e, os.ErrNotExist) && !errors.Is(e, unix.EINVAL) {
			return e
		}
		gids = append(gids, GIDEntry{Index: i, GID: gid, RoCEv2: strings.TrimSpace(string(typ)) == "RoCE v2"})
		return nil
	}
	// A typical RoCE port has only a few live GIDs in a table of 1024
	// slots. One device query returns the valid entries across all ports.
	var entries [64]C.struct_np_gid_record
	n := C.np_gid_table((*C.struct_ibv_context)(d.native), &entries[0], C.size_t(len(entries)))
	if n >= 0 {
		if n > C.ssize_t(len(entries)) {
			return nil, syscall.EIO
		}
		for _, v := range entries[:int(n)] {
			if uint32(v.port) != uint32(port) {
				continue
			}
			if err = add(int(v.index), *(*[16]byte)(unsafe.Pointer(&v.gid[0]))); err != nil {
				return nil, err
			}
		}
		return gids, nil
	}
	// Old libraries lack the batch symbol. EINVAL/ENOSPC also denote an
	// array too small for a multitenant device; enumerate this port exactly.
	switch syscall.Errno(-n) {
	case unix.EOPNOTSUPP, unix.ENOSYS, unix.EINVAL, unix.ENOSPC:
	default:
		return nil, syscall.Errno(-n)
	}
	for i := 0; i < int(p.gid_tbl_len); i++ {
		var gid [16]byte
		rc, e := C.np_query_gid((*C.struct_ibv_context)(d.native), C.uint8_t(port), C.int(i), (*C.uint8_t)(&gid[0]))
		if e = commandError(rc, e); e != nil {
			if errors.Is(e, unix.ENODATA) || errors.Is(e, unix.ENOENT) {
				continue
			}
			return nil, e
		}
		if err = add(i, gid); err != nil {
			return nil, err
		}
	}
	return gids, nil
}

func (b *nativeVerbs) AllocPD(d *Device) (*PD, error) {
	if d == nil || d.owner != b {
		return nil, syscall.EINVAL
	}
	d.life.RLock()
	defer d.life.RUnlock()
	if d.closing {
		return nil, syscall.EBADF
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if d == nil || d.native == nil {
		return nil, syscall.EINVAL
	}
	p, err := C.ibv_alloc_pd((*C.struct_ibv_context)(d.native))
	if p == nil {
		return nil, pointerError(err)
	}
	d.children++
	return &PD{nativePDState: nativePDState{nativeHandle: nativeHandle{owner: b}, native: unsafe.Pointer(p), dev: d}}, nil
}

func (b *nativeVerbs) DeallocPD(pd *PD) error {
	if pd == nil || pd.owner != b {
		return syscall.EINVAL
	}
	pd.life.Lock()
	defer pd.life.Unlock()

	b.mu.Lock()
	defer b.mu.Unlock()
	if pd.native == nil {
		return syscall.EINVAL
	}
	rc, err := C.ibv_dealloc_pd((*C.struct_ibv_pd)(pd.native))
	if err = commandError(rc, err); err != nil {
		return err
	}
	pd.dev.children--
	pd.native = nil
	return nil
}

func (b *nativeVerbs) RegisterMR(pd *PD, data []byte, access AccessFlags) (*MR, error) {
	if pd == nil || pd.owner != b {
		return nil, syscall.EINVAL
	}
	pd.life.Lock()
	defer pd.life.Unlock()

	if pd.native == nil || !isPoolMapping(data) || access & ^(AccessLocalWrite|AccessRemoteWrite) != 0 {
		return nil, syscall.EINVAL
	}
	var mask C.int
	if access&AccessLocalWrite != 0 {
		mask |= C.IBV_ACCESS_LOCAL_WRITE
	}
	if access&AccessRemoteWrite != 0 {
		mask |= C.IBV_ACCESS_REMOTE_WRITE
	}
	p, err := C.np_register_slab((*C.struct_ibv_pd)(pd.native), unsafe.Pointer(&data[0]), C.size_t(len(data)), mask)
	if p == nil {
		return nil, pointerError(err)
	}
	return &MR{nativeMRState: nativeMRState{nativeHandle: nativeHandle{owner: b}, native: unsafe.Pointer(p)}, Addr: uint64(uintptr(p.addr)), LKey: uint32(p.lkey), RKey: uint32(p.rkey)}, nil
}

func (b *nativeVerbs) DeregisterMR(mr *MR) error {
	if mr == nil || mr.owner != b {
		return syscall.EINVAL
	}
	mr.life.Lock()
	defer mr.life.Unlock()

	if mr.native == nil {
		return syscall.EINVAL
	}
	rc, err := C.ibv_dereg_mr((*C.struct_ibv_mr)(mr.native))
	if err = commandError(rc, err); err != nil {
		return err
	}
	mr.native = nil
	return nil
}

func (b *nativeVerbs) CreateCQ(d *Device, depth, vector int) (*CQ, error) {
	if d == nil || d.owner != b {
		return nil, syscall.EINVAL
	}
	d.life.RLock()
	defer d.life.RUnlock()
	if d.closing {
		return nil, syscall.EBADF
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if d == nil || d.native == nil || depth < 1 || depth > d.MaxCQE || vector < 0 || vector >= d.NumCompVectors {
		return nil, syscall.EINVAL
	}
	ctx := (*C.struct_ibv_context)(d.native)
	ch, err := C.ibv_create_comp_channel(ctx)
	if ch == nil {
		return nil, pointerError(err)
	}
	if err = pollableFD(int(ch.fd)); err != nil {
		C.ibv_destroy_comp_channel(ch)
		return nil, err
	}
	native, err := C.np_create_cq(ctx, C.int(depth), ch, C.int(vector))
	if native == nil {
		C.ibv_destroy_comp_channel(ch)
		return nil, pointerError(err)
	}
	cq := &CQ{nativeCQState: nativeCQState{nativeHandle: nativeHandle{owner: b}, native: unsafe.Pointer(native), nativeChannel: unsafe.Pointer(ch), dev: d, batch: new(nativeCQBatch)}, FD: int(ch.fd)}
	b.cqs[cq.native] = cq
	d.children++
	return cq, nil
}

func (b *nativeVerbs) DestroyCQ(cq *CQ) error {
	if cq == nil || cq.owner != b {
		return syscall.EINVAL
	}
	cq.life.Lock()
	defer cq.life.Unlock()

	if cq.nativeChannel == nil {
		return syscall.EINVAL
	}
	if cq.native != nil {
		if cq.batch.unacked != 0 {
			return syscall.EBUSY
		}
		// destroy_cq may wait for events still queued on the channel as
		// well as events already retrieved by DrainCompEvents. Leave both
		// forms of ownership with the sole CQ reader for a retry.
		fds := []unix.PollFd{{Fd: int32(cq.FD), Events: unix.POLLIN}}
		for {
			_, err := unix.Poll(fds, 0)
			if err == unix.EINTR {
				continue
			}
			if err != nil {
				return err
			}
			break
		}
		if fds[0].Revents&unix.POLLIN != 0 {
			return syscall.EBUSY
		}
		key := cq.native
		rc, err := C.ibv_destroy_cq((*C.struct_ibv_cq)(key))
		if err = commandError(rc, err); err != nil {
			return err
		}
		b.mu.Lock()
		if b.cqs[key] == cq {
			delete(b.cqs, key)
		}
		b.mu.Unlock()
		cq.native = nil
	}
	rc, err := C.ibv_destroy_comp_channel((*C.struct_ibv_comp_channel)(cq.nativeChannel))
	if err = commandError(rc, err); err != nil {
		return err
	}
	cq.nativeChannel = nil
	b.mu.Lock()
	cq.dev.children--
	b.mu.Unlock()
	return nil
}

func (b *nativeVerbs) CreateQP(pd *PD, cq *CQ, sq, rq int) (*QP, error) {
	return b.createQPWithInline(pd, cq, sq, rq, 256)
}

func (b *nativeVerbs) createQPWithInline(pd *PD, cq *CQ, sq, rq, requested int) (*QP, error) {
	if pd == nil || cq == nil || pd.owner != b || cq.owner != b {
		return nil, syscall.EINVAL
	}
	pd.life.Lock()
	defer pd.life.Unlock()
	cq.life.Lock()
	defer cq.life.Unlock()
	if pd.dev != cq.dev || pd.native == nil || cq.native == nil || sq <= 0 || rq <= 0 || sq > math.MaxInt32 || rq > math.MaxInt32 || requested < 0 || requested > pd.dev.MaxInlineData {
		return nil, syscall.EINVAL
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	inline := C.uint32_t(requested)
	p, err := C.np_create_qp((*C.struct_ibv_pd)(pd.native), (*C.struct_ibv_cq)(cq.native), C.int(sq), C.int(rq), &inline)
	if p == nil {
		return nil, pointerError(err)
	}
	q := &QP{nativeQPState: nativeQPState{nativeHandle: nativeHandle{owner: b}, native: unsafe.Pointer(p), nativeInlineLimit: int(inline), batch: newNativeSendBatch(int(inline))}, Number: uint32(p.qp_num)}
	b.qps[q.native] = q
	return q, nil
}

func (b *nativeVerbs) ModifyQPToInit(q *QP, port uint8) error {
	if q == nil || q.owner != b {
		return syscall.EINVAL
	}
	q.life.Lock()
	defer q.life.Unlock()

	if q.native == nil || port == 0 {
		return syscall.EINVAL
	}
	rc, err := C.np_qp_init((*C.struct_ibv_qp)(q.native), C.uint8_t(port))
	if err = commandError(rc, err); err == nil {
		q.nativePort = port
	}
	return err
}

func (b *nativeVerbs) ModifyQPToRTR(q *QP, path QPPath) error {
	if q == nil || q.owner != b {
		return syscall.EINVAL
	}
	q.life.Lock()
	defer q.life.Unlock()

	if q.native == nil || q.nativePort == 0 || path.QPN == 0 || path.QPN > 0xffffff || path.PSN > 0xffffff || path.GIDIndex < 0 || path.GIDIndex > 255 || path.MTU < 1 || path.MTU > 5 {
		return syscall.EINVAL
	}
	rc, err := C.np_qp_rtr((*C.struct_ibv_qp)(q.native), C.uint8_t(q.nativePort), C.uint8_t(path.MTU), C.uint32_t(path.QPN), C.uint32_t(path.PSN), C.uint16_t(path.LID), C.uint8_t(path.GIDIndex), (*C.uint8_t)(&path.GID[0]))
	return commandError(rc, err)
}

func (b *nativeVerbs) ModifyQPToRTS(q *QP, psn uint32) error {
	if q == nil || q.owner != b {
		return syscall.EINVAL
	}
	q.life.Lock()
	defer q.life.Unlock()

	if q.native == nil || psn > 0xffffff {
		return syscall.EINVAL
	}
	rc, err := C.np_qp_rts((*C.struct_ibv_qp)(q.native), C.uint32_t(psn))
	return commandError(rc, err)
}

func (b *nativeVerbs) ModifyQPToError(q *QP) error {
	if q == nil || q.owner != b {
		return syscall.EINVAL
	}
	q.life.Lock()
	defer q.life.Unlock()

	if q.native == nil {
		return syscall.EINVAL
	}
	rc, err := C.np_qp_err((*C.struct_ibv_qp)(q.native))
	return commandError(rc, err)
}

func (b *nativeVerbs) DestroyQP(q *QP) error {
	if q == nil || q.owner != b {
		return syscall.EINVAL
	}
	q.life.Lock()
	defer q.life.Unlock()

	if q.native == nil {
		return syscall.EINVAL
	}
	key := q.native
	rc, err := C.ibv_destroy_qp((*C.struct_ibv_qp)(key))
	if err = commandError(rc, err); err != nil {
		return err
	}
	b.mu.Lock()
	if b.qps[key] == q {
		delete(b.qps, key)
	}
	b.mu.Unlock()
	q.native = nil
	return nil
}

func (b *nativeVerbs) NextAsyncEvent(ctx context.Context, d *Device) (AsyncEvent, error) {
	if d == nil || d.owner != b || d.asyncDone == nil {
		return AsyncEvent{}, syscall.EINVAL
	}
	for {
		if err := ctx.Err(); err != nil {
			return AsyncEvent{}, err
		}
		d.eventMu.Lock()
		if len(d.events) != 0 {
			ev := d.events[0]
			d.events[0] = AsyncEvent{}
			d.events = d.events[1:]
			if len(d.events) != 0 {
				signal(d.ready)
			}
			d.eventMu.Unlock()
			return ev, nil
		}
		d.eventMu.Unlock()
		select {
		case <-ctx.Done():
			return AsyncEvent{}, ctx.Err()
		case <-d.ready:
		case <-d.asyncDone:
			// The fd can report a final event immediately before HUP.
			d.eventMu.Lock()
			pending := len(d.events) != 0
			d.eventMu.Unlock()
			if pending {
				continue
			}
			if d.asyncErr != nil {
				return AsyncEvent{}, d.asyncErr
			}
			return AsyncEvent{}, os.ErrClosed
		}
	}
}

// Keep acknowledging async events while Go consumers are canceled and CQs
// are being destroyed. ibv_destroy_{qp,cq} waits for all of its event acks.
func (b *nativeVerbs) readAsync(d *Device, ctx *C.struct_ibv_context, fd int) error {
	fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}, {Fd: int32(d.wake[0]), Events: unix.POLLIN}}
	for {
		_, err := unix.Poll(fds, -1)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return err
		}
		if fds[1].Revents != 0 {
			return nil
		}
		if fds[0].Revents&unix.POLLIN == 0 {
			return fmt.Errorf("rdma: async fd poll %#x: %w", fds[0].Revents, unix.ENODEV)
		}
		var raw C.struct_ibv_async_event
		rc, err := C.ibv_get_async_event(ctx, &raw)
		if rc != 0 {
			if err == unix.EINTR || err == unix.EAGAIN {
				continue
			}
			return pointerError(err)
		}
		var ev AsyncEvent
		deliver := true
		switch raw.event_type {
		case C.IBV_EVENT_QP_FATAL:
			b.mu.Lock()
			ev.QP = b.qps[C.np_event_object(&raw)]
			b.mu.Unlock()
			ev.Kind, deliver = EventQPFatal, ev.QP != nil
		case C.IBV_EVENT_CQ_ERR:
			b.mu.Lock()
			ev.CQ = b.cqs[C.np_event_object(&raw)]
			b.mu.Unlock()
			ev.Kind, deliver = EventCQErr, ev.CQ != nil
		case C.IBV_EVENT_PORT_ERR:
			ev.Kind, ev.Port = EventPortErr, uint8(C.np_event_port(&raw))
		case C.IBV_EVENT_DEVICE_FATAL:
			ev.Kind = EventDeviceFatal
		default:
			deliver = false
		}
		C.ibv_ack_async_event(&raw)
		if deliver {
			d.eventMu.Lock()
			d.events = append(d.events, ev)
			d.eventMu.Unlock()
			signal(d.ready)
		}
	}
}
