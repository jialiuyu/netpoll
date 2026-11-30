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
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"syscall"
	"time"

	"github.com/cloudwego/netpoll"
)

// Every exchange uses the original TCP socket through READY. Only then may the
// OOB monitor (or the TCP fallback transport) take ownership of that socket.
type oobHandshake struct {
	tcp        *net.TCPConn
	deadline   time.Time
	cfg        Config
	manager    *Manager
	managerErr error
	conn       *RDMAConnection
	local      HelloFrame
	gidIndex   int
	activate   bool
}

func clientHandshake(tcp *net.TCPConn, src *managerSource, deadline time.Time) (netpoll.Connection, error) {
	return runHandshake(tcp, src, deadline, (*oobHandshake).client)
}

func serverHandshake(tcp *net.TCPConn, src *managerSource, deadline time.Time, activate bool) (netpoll.Connection, error) {
	return runHandshake(tcp, src, deadline, func(h *oobHandshake) (netpoll.Connection, error) { h.activate = activate; return h.server() })
}

func runHandshake(tcp *net.TCPConn, src *managerSource, deadline time.Time, exchange func(*oobHandshake) (netpoll.Connection, error)) (netpoll.Connection, error) {
	cfg := src.config()
	deadline = earlier(deadline, time.Now().Add(cfg.HandshakeTimeout))
	h := &oobHandshake{tcp: tcp, deadline: deadline, cfg: cfg}
	if err := tcp.SetDeadline(deadline); err != nil {
		return nil, handshakeIOError(err)
	}
	h.manager, h.managerErr = src.getUntil(deadline)
	if errors.Is(h.managerErr, netpoll.ErrDialTimeout) {
		return nil, h.managerErr
	}
	if h.manager != nil {
		h.cfg = h.manager.cfg
	}
	result, err := exchange(h)
	if h.conn != nil && result != h.conn {
		err = errors.Join(err, h.conn.transport.close())
	}
	if h.manager != nil {
		switch {
		case err != nil:
			h.manager.stats.HandshakesFailed.Add(1)
		case result == h.conn:
			h.manager.stats.HandshakesOK.Add(1)
		default:
			h.manager.stats.HandshakesFallbackTCP.Add(1)
		}
	}
	if err != nil && result != nil {
		_ = result.Close()
		return nil, err
	}
	return result, err
}

func handshakeIOError(err error) error {
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return errors.Join(netpoll.Exception(netpoll.ErrDialTimeout, "RDMA handshake"), err)
	}
	return closedCause(err)
}

func readHello(r io.Reader) (HelloFrame, error) {
	var b [helloSize]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return HelloFrame{}, handshakeIOError(err)
	}
	h, err := decodeHelloFrame(b[:])
	if err != nil {
		return HelloFrame{}, netpoll.Exception(netpoll.ErrUnsupported, err.Error())
	}
	return h, nil
}

func writeHello(w io.Writer, h HelloFrame) error {
	b, err := h.encode()
	if err != nil {
		return err
	}
	if _, err = w.Write(b[:]); err != nil {
		return handshakeIOError(err)
	}
	return nil
}

func helloFlags(cfg Config) HelloFlags {
	var flags HelloFlags
	if cfg.DataMode != DataModeWriteImmOnly {
		flags |= HelloFlagCapSend
	}
	if cfg.DataMode != DataModeSendOnly {
		// Lease is also the common target when the two preferences differ.
		flags |= HelloFlagCapWriteLease
		if cfg.WriteTargetMode == WriteTargetStaticRing {
			flags |= HelloFlagCapWriteRing
		}
	}
	if cfg.MaxInlineData > 0 {
		flags |= HelloFlagCapInline
	}
	if cfg.EnableTCPFallback {
		flags |= HelloFlagAllowTCPFallback
	}
	return flags
}

func negotiateModes(cfg Config, peer HelloFrame) (DataMode, WriteTargetMode, error) {
	data, target := cfg.DataMode, cfg.WriteTargetMode
	if data == DataModeHybrid {
		data = peer.DataMode
	} else if peer.DataMode != DataModeHybrid && data != peer.DataMode {
		return 0, 0, netpoll.Exception(netpoll.ErrUnsupported, "incompatible RDMA data modes")
	}
	if peer.WriteTargetMode != target {
		target = WriteTargetLease
	}
	var required HelloFlags
	if data != DataModeWriteImmOnly {
		required |= HelloFlagCapSend
	}
	if data != DataModeSendOnly {
		if target == WriteTargetStaticRing {
			required |= HelloFlagCapWriteRing
		} else {
			required |= HelloFlagCapWriteLease
		}
	}
	if peer.Flags&required != required {
		return 0, 0, netpoll.Exception(netpoll.ErrUnsupported, "missing RDMA data capabilities")
	}
	return data, target, nil
}

func selectGID(entries []GIDEntry, index int, localIP net.IP) (GIDEntry, error) {
	first := -1
	for i, e := range entries {
		if e.Index < 0 || e.GID == ([16]byte{}) {
			continue
		}
		if index >= 0 {
			if e.Index == index {
				return e, nil
			}
			continue
		}
		if !e.RoCEv2 {
			continue
		}
		if first < 0 {
			first = i
		}
		if ip := net.IP(e.GID[:]).To4(); ip != nil && ip.Equal(localIP) {
			return e, nil
		}
	}
	if first >= 0 {
		return entries[first], nil
	}
	if index >= 0 {
		return GIDEntry{}, fmt.Errorf("rdma: invalid GID index %d", index)
	}
	return GIDEntry{}, fmt.Errorf("%w: no usable RoCEv2 GID", errDeviceUnavailable)
}

func (h *oobHandshake) queryPath() (PortAttr, GIDEntry, error) {
	m := h.manager
	// Close stops admission under mu before destroying the device. A new
	// handshake must not wait behind an existing reader's outstanding Slice.
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return PortAttr{}, GIDEntry{}, errManagerClosed
	}
	if m.admissionErr != nil {
		return PortAttr{}, GIDEntry{}, m.admissionErr
	}
	port, err := m.backend.QueryPort(m.dev, h.cfg.PortNum)
	if err != nil {
		return PortAttr{}, GIDEntry{}, err
	}
	if !port.Active || port.ActiveMTU < 1 || port.ActiveMTU > 5 {
		return PortAttr{}, GIDEntry{}, fmt.Errorf("%w: inactive port or invalid MTU", errDeviceUnavailable)
	}
	entries, err := m.backend.QueryGIDs(m.dev, h.cfg.PortNum)
	if err != nil {
		return PortAttr{}, GIDEntry{}, err
	}
	gid, err := selectGID(entries, h.cfg.GIDIndex, h.tcp.LocalAddr().(*net.TCPAddr).IP)
	return port, gid, err
}

// prepare obtains the path and finishes preposting all receives in INIT before
// an address or QPN is advertised on the wire.
func (h *oobHandshake) prepare(target WriteTargetMode) error {
	if h.managerErr != nil {
		return h.managerErr
	}
	port, gid, err := h.queryPath()
	if err != nil {
		return err
	}
	var psn [4]byte
	if _, err = rand.Read(psn[1:]); err != nil {
		return err
	}
	h.conn, err = newHandshakeConnection(h.manager, h.tcp.LocalAddr(), h.tcp.RemoteAddr(), h.deadline, target)
	if err != nil {
		return err
	}
	h.local = h.conn.localHello()
	if h.local.QPN == 0 {
		return errManagerClosed
	}
	h.local.Flags = helloFlags(h.cfg)
	if h.local.MaxInlineData == 0 {
		h.local.Flags &^= HelloFlagCapInline
	}
	h.local.GID, h.local.LID, h.local.MTU = gid.GID, port.LID, port.ActiveMTU
	h.gidIndex, h.local.PSN = gid.Index, binary.BigEndian.Uint32(psn[:])
	return nil
}

func validatePeer(h HelloFrame) error {
	if h.QPN == 0 || h.QPN > 0xffffff || h.PSN > 0xffffff || h.MTU < 1 || h.MTU > 5 ||
		h.GID == ([16]byte{}) || h.RecvSlotSize != recvBlockSize || h.ReservedCtrlCredits != reservedCtrl || h.InitialDataRQCredits == 0 {
		return netpoll.Exception(netpoll.ErrUnsupported, "invalid RDMA hello path or receive geometry")
	}
	if h.WriteTargetMode == WriteTargetStaticRing {
		n := h.StaticRingSize
		if n < 64<<10 || n > 4<<20 || n&(n-1) != 0 || h.StaticRingAddr > math.MaxUint64-uint64(n) {
			return netpoll.Exception(netpoll.ErrUnsupported, "invalid RDMA hello static ring")
		}
	}
	return nil
}

// A peer may advertise an inline limit even when policy disables inline use.
// Only the capability bit enables that optimization for this connection.
func (h *oobHandshake) connect(peer HelloFrame, data DataMode, target WriteTargetMode) error {
	peer.DataMode, peer.WriteTargetMode = data, target
	if peer.Flags&HelloFlagCapInline == 0 {
		peer.MaxInlineData = 0
	}
	if peer.MTU > h.local.MTU {
		peer.MTU = h.local.MTU
	}
	if target == WriteTargetLease {
		peer.StaticRingAddr, peer.StaticRingRKey, peer.StaticRingSize = 0, 0, 0
	}
	return h.conn.connectNegotiated(peer, data, target, h.gidIndex, h.local.PSN)
}

func canFallback(err error) bool {
	return errors.Is(err, errDeviceUnavailable) || errors.Is(err, errBackendUnavailable) || errors.Is(err, ErrPoolBusy) ||
		errors.Is(err, syscall.ENODEV) || errors.Is(err, syscall.ENOMEM) || errors.Is(err, syscall.ENOSPC)
}

func (h *oobHandshake) client() (netpoll.Connection, error) {
	err := h.prepare(h.cfg.WriteTargetMode)
	if err != nil {
		if !h.cfg.EnableTCPFallback || !canFallback(err) {
			return nil, err
		}
		h.local = HelloFrame{Status: HelloStatusFallbackTCP, Flags: helloFlags(h.cfg), DataMode: h.cfg.DataMode, WriteTargetMode: h.cfg.WriteTargetMode}
	}
	if err = writeHello(h.tcp, h.local); err != nil {
		return nil, err
	}
	peer, err := readHello(h.tcp)
	if err != nil {
		return nil, err
	}
	switch peer.Status {
	case HelloStatusFallbackTCP:
		if !h.cfg.EnableTCPFallback || peer.Flags&HelloFlagAllowTCPFallback == 0 {
			return nil, netpoll.Exception(netpoll.ErrUnsupported, "TCP fallback disabled")
		}
	case HelloStatusRejectUnsupported:
		return nil, netpoll.Exception(netpoll.ErrUnsupported, "peer rejected RDMA negotiation")
	case HelloStatusRejectNoResource:
		return nil, fmt.Errorf("rdma: peer rejected connection: %w", ErrPoolBusy)
	case HelloStatusOK:
		if h.local.Status != HelloStatusOK {
			return nil, netpoll.Exception(netpoll.ErrUnsupported, "peer ignored TCP fallback request")
		}
		if err = validatePeer(peer); err != nil {
			return nil, err
		}
		data, target, err := negotiateModes(h.cfg, peer)
		if err != nil {
			return nil, err
		}
		if data != peer.DataMode || target != peer.WriteTargetMode || peer.MTU > h.local.MTU {
			return nil, netpoll.Exception(netpoll.ErrUnsupported, "invalid negotiated server hello")
		}
		if err = h.connect(peer, data, target); err != nil {
			return nil, err
		}
	}
	if _, err = io.WriteString(h.tcp, ReadyFrame); err != nil {
		return nil, handshakeIOError(err)
	}
	return h.handoff(peer.Status)
}

func (h *oobHandshake) server() (netpoll.Connection, error) {
	peer, err := readHello(h.tcp)
	if err != nil {
		return nil, err
	}
	fallback := h.cfg.EnableTCPFallback && peer.Flags&HelloFlagAllowTCPFallback != 0
	switch peer.Status {
	case HelloStatusFallbackTCP:
		if !fallback {
			return h.reject(HelloStatusRejectUnsupported, netpoll.Exception(netpoll.ErrUnsupported, "TCP fallback disabled"))
		}
		return h.reply(HelloFrame{Status: HelloStatusFallbackTCP, Flags: HelloFlagAllowTCPFallback})
	case HelloStatusOK:
	default:
		return h.reject(HelloStatusRejectUnsupported, netpoll.Exception(netpoll.ErrUnsupported, "invalid client hello status"))
	}
	if err = validatePeer(peer); err != nil {
		return h.reject(HelloStatusRejectUnsupported, err)
	}
	data, target, err := negotiateModes(h.cfg, peer)
	if err != nil {
		return h.reject(HelloStatusRejectUnsupported, err)
	}
	if err = h.prepare(target); err == nil {
		err = h.connect(peer, data, target)
	}
	if err != nil {
		if canFallback(err) {
			if fallback {
				return h.reply(HelloFrame{Status: HelloStatusFallbackTCP, Flags: HelloFlagAllowTCPFallback})
			}
			return h.reject(HelloStatusRejectNoResource, err)
		}
		return h.reject(HelloStatusRejectUnsupported, err)
	}
	h.local.DataMode, h.local.WriteTargetMode = data, target
	if peer.MTU < h.local.MTU {
		h.local.MTU = peer.MTU
	}
	return h.reply(h.local)
}

func (h *oobHandshake) reject(status HelloStatus, cause error) (netpoll.Connection, error) {
	return nil, errors.Join(cause, writeHello(h.tcp, HelloFrame{Status: status}))
}

func (h *oobHandshake) reply(reply HelloFrame) (netpoll.Connection, error) {
	if err := writeHello(h.tcp, reply); err != nil {
		return nil, err
	}
	var ready [len(ReadyFrame)]byte
	if _, err := io.ReadFull(h.tcp, ready[:]); err != nil {
		return nil, handshakeIOError(err)
	}
	if err := decodeReadyFrame(ready[:]); err != nil {
		return nil, netpoll.Exception(netpoll.ErrUnsupported, err.Error())
	}
	if reply.Status == HelloStatusOK && h.activate {
		h.conn.events.acceptPending.Store(true)
	}
	return h.handoff(reply.Status)
}

func (h *oobHandshake) handoff(status HelloStatus) (netpoll.Connection, error) {
	if err := h.tcp.SetDeadline(time.Time{}); err != nil {
		return nil, handshakeIOError(err)
	}
	if status == HelloStatusFallbackTCP {
		return wrapFallbackTCP(h.tcp)
	}
	if err := h.conn.attachOOB(h.tcp); err != nil {
		return nil, err
	}
	return h.conn, nil
}
