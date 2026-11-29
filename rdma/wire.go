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

package rdma

import (
	"encoding/binary"
	"errors"
)

const (
	helloMagic  = "NPRD"
	wireVersion = 1
	helloSize   = 64
	// ReadyFrame is the complete third message of the v1 OOB handshake.
	ReadyFrame = "RDY1"
	// MaxExtentsPerGrant bounds both the wire payload and per-lease storage.
	MaxExtentsPerGrant  = 16
	leaseHeaderSize     = 16
	leaseExtentSize     = 16
	maxLeaseExtentBytes = 1 << 20
	maxLeaseBytes       = MaxExtentsPerGrant * maxLeaseExtentBytes
)

// HelloStatus is the negotiation result in byte 5 of a v1 hello.
type HelloStatus = uint8

const (
	HelloStatusOK HelloStatus = iota
	HelloStatusRejectUnsupported
	HelloStatusRejectNoResource
	HelloStatusFallbackTCP
)

// HelloFlags is the capability and fallback mask in byte 7 of a v1 hello.
type HelloFlags = uint8

const (
	HelloFlagCapSend HelloFlags = 1 << iota
	HelloFlagCapWriteLease
	HelloFlagCapWriteRing
	HelloFlagCapInline
	HelloFlagAllowTCPFallback
)

const helloFlagsV1 = HelloFlagCapSend | HelloFlagCapWriteLease | HelloFlagCapWriteRing | HelloFlagCapInline | HelloFlagAllowTCPFallback

// HelloFrame holds the fields of a v1 client or server hello in host byte order.
// The handshake interprets Status and validates negotiated device parameters.
type HelloFrame struct {
	Status               HelloStatus
	DataMode             DataMode
	WriteTargetMode      WriteTargetMode
	Flags                HelloFlags
	QPN                  uint32
	PSN                  uint32
	GID                  [16]byte
	LID                  uint16
	MTU                  uint8
	ReservedCtrlCredits  uint8
	RecvSlotSize         uint32
	InitialDataRQCredits uint32
	MaxInlineData        uint32
	StaticRingAddr       uint64
	StaticRingRKey       uint32
	StaticRingSize       uint32
}

func (h HelloFrame) validate() error {
	if h.Status > HelloStatusFallbackTCP {
		return errors.New("rdma: reserved hello status")
	}
	if h.Flags&^helloFlagsV1 != 0 {
		return errors.New("rdma: reserved hello flags")
	}
	if h.DataMode > DataModeWriteImmOnly || h.WriteTargetMode > WriteTargetStaticRing {
		return errors.New("rdma: invalid hello mode")
	}
	return nil
}

func (h HelloFrame) encode() ([helloSize]byte, error) {
	var b [helloSize]byte
	if err := h.validate(); err != nil {
		return b, err
	}
	copy(b[:4], helloMagic)
	b[4] = wireVersion
	b[5] = h.Status
	b[6] = byte(h.WriteTargetMode)<<4 | byte(h.DataMode)
	b[7] = h.Flags
	binary.BigEndian.PutUint32(b[8:12], h.QPN)
	binary.BigEndian.PutUint32(b[12:16], h.PSN)
	copy(b[16:32], h.GID[:])
	binary.BigEndian.PutUint16(b[32:34], h.LID)
	b[34], b[35] = h.MTU, h.ReservedCtrlCredits
	binary.BigEndian.PutUint32(b[36:40], h.RecvSlotSize)
	binary.BigEndian.PutUint32(b[40:44], h.InitialDataRQCredits)
	binary.BigEndian.PutUint32(b[44:48], h.MaxInlineData)
	binary.BigEndian.PutUint64(b[48:56], h.StaticRingAddr)
	binary.BigEndian.PutUint32(b[56:60], h.StaticRingRKey)
	binary.BigEndian.PutUint32(b[60:64], h.StaticRingSize)
	return b, nil
}

func decodeHelloFrame(b []byte) (HelloFrame, error) {
	if len(b) != helloSize || string(b[:4]) != helloMagic || b[4] != wireVersion {
		return HelloFrame{}, errors.New("rdma: invalid hello header")
	}
	h := HelloFrame{
		Status:               b[5],
		DataMode:             DataMode(b[6] & 0xf),
		WriteTargetMode:      WriteTargetMode(b[6] >> 4),
		Flags:                b[7],
		QPN:                  binary.BigEndian.Uint32(b[8:12]),
		PSN:                  binary.BigEndian.Uint32(b[12:16]),
		LID:                  binary.BigEndian.Uint16(b[32:34]),
		MTU:                  b[34],
		ReservedCtrlCredits:  b[35],
		RecvSlotSize:         binary.BigEndian.Uint32(b[36:40]),
		InitialDataRQCredits: binary.BigEndian.Uint32(b[40:44]),
		MaxInlineData:        binary.BigEndian.Uint32(b[44:48]),
		StaticRingAddr:       binary.BigEndian.Uint64(b[48:56]),
		StaticRingRKey:       binary.BigEndian.Uint32(b[56:60]),
		StaticRingSize:       binary.BigEndian.Uint32(b[60:64]),
	}
	copy(h.GID[:], b[16:32])
	if err := h.validate(); err != nil {
		return HelloFrame{}, err
	}
	return h, nil
}

func decodeReadyFrame(b []byte) error {
	if string(b) != ReadyFrame {
		return errors.New("rdma: invalid ready frame")
	}
	return nil
}

// MsgType occupies bits 31..29 of immediate data. Type 7 is reserved.
type MsgType uint8

const (
	DATA_SEND MsgType = iota
	DATA_WRITE_LEASE
	DATA_WRITE_RING
	CTRL_LEASE_REQ
	CTRL_LEASE_GRANT
	CTRL_CREDIT
	CTRL_FIN
)

// immediate is the host-order view consumed and produced by VerbsBackend. The
// hardware adapter converts the packed word to/from network order exactly once.
// Only the fields assigned to Type in the v1 layout carry data.
type immediate struct {
	Type                MsgType
	RQCredit            uint16
	RingCreditUnits     uint32 // DATA_SEND, in units of 64 bytes
	LeaseID             uint16 // DATA_WRITE_LEASE
	Flags               uint8  // DATA_WRITE_LEASE
	TotalWaveWriteBytes uint32 // DATA_WRITE_RING, exact bytes
	RingCreditBytes     uint32 // CTRL_CREDIT, exact bytes
}

func (m immediate) encode() (uint32, error) {
	var payload uint32
	var creditShift uint
	switch m.Type {
	case DATA_SEND:
		creditShift, payload = 19, m.RingCreditUnits
	case DATA_WRITE_LEASE:
		creditShift, payload = 22, uint32(m.Flags)<<16|uint32(m.LeaseID)
	case DATA_WRITE_RING:
		creditShift, payload = 23, m.TotalWaveWriteBytes
	case CTRL_LEASE_REQ, CTRL_LEASE_GRANT:
		creditShift = 19
	case CTRL_CREDIT:
		creditShift, payload = 22, m.RingCreditBytes
	case CTRL_FIN:
		creditShift = 29
	default:
		return 0, errors.New("rdma: reserved immediate type")
	}
	// Raw byte counts have no sentinel encoding. Split larger waves or credit
	// returns across messages instead of truncating an exact power of two.
	if uint32(m.RQCredit) >= 1<<(29-creditShift) || payload >= 1<<creditShift {
		return 0, errors.New("rdma: immediate field overflow")
	}
	return uint32(m.Type)<<29 | uint32(m.RQCredit)<<creditShift | payload, nil
}

func decodeImmediate(word uint32) (immediate, error) {
	m := immediate{Type: MsgType(word >> 29)}
	data := word & (1<<29 - 1)
	switch m.Type {
	case DATA_SEND:
		m.RQCredit = uint16(data >> 19)
		m.RingCreditUnits = data & (1<<19 - 1)
	case DATA_WRITE_LEASE:
		m.RQCredit = uint16(data >> 22)
		m.Flags = uint8(data>>16) & 0x3f
		m.LeaseID = uint16(data)
	case DATA_WRITE_RING:
		m.RQCredit = uint16(data >> 23)
		m.TotalWaveWriteBytes = data & (1<<23 - 1)
	case CTRL_LEASE_REQ, CTRL_LEASE_GRANT:
		m.RQCredit = uint16(data >> 19)
		if data&(1<<19-1) != 0 {
			return immediate{}, errors.New("rdma: nonzero lease immediate reserved bits")
		}
	case CTRL_CREDIT:
		m.RQCredit = uint16(data >> 22)
		m.RingCreditBytes = data & (1<<22 - 1)
	case CTRL_FIN:
		if data != 0 {
			return immediate{}, errors.New("rdma: nonzero FIN reserved bits")
		}
	default:
		return immediate{}, errors.New("rdma: reserved immediate type")
	}
	return m, nil
}

// v1 request, big endian: leaseID:u16, reserved:u16, reqBytes:u32,
// flags:u32, reserved:u32. Both reserved fields must be zero.
type leaseRequest struct {
	LeaseID  uint16
	ReqBytes uint32
	Flags    uint32
}

func (r leaseRequest) encode() ([leaseHeaderSize]byte, error) {
	var b [leaseHeaderSize]byte
	if r.ReqBytes == 0 || r.ReqBytes > maxLeaseBytes {
		return b, errors.New("rdma: invalid lease request size")
	}
	binary.BigEndian.PutUint16(b[:2], r.LeaseID)
	binary.BigEndian.PutUint32(b[4:8], r.ReqBytes)
	binary.BigEndian.PutUint32(b[8:12], r.Flags)
	return b, nil
}

func decodeLeaseRequest(b []byte) (leaseRequest, error) {
	if len(b) != leaseHeaderSize || binary.BigEndian.Uint16(b[2:4]) != 0 || binary.BigEndian.Uint32(b[12:16]) != 0 {
		return leaseRequest{}, errors.New("rdma: invalid lease request header")
	}
	r := leaseRequest{
		LeaseID:  binary.BigEndian.Uint16(b[:2]),
		ReqBytes: binary.BigEndian.Uint32(b[4:8]),
		Flags:    binary.BigEndian.Uint32(b[8:12]),
	}
	if r.ReqBytes == 0 || r.ReqBytes > maxLeaseBytes {
		return leaseRequest{}, errors.New("rdma: invalid lease request size")
	}
	return r, nil
}

// LeaseExtent describes the usable bytes of one remote lease block.
type LeaseExtent struct {
	RAddr  uint64
	RKey   uint32
	Length uint32
}

// v1 grant, big endian: leaseID:u16, count:u16, totalBytes:u32, reserved:u64,
// then count extents of (raddr:u64, rkey:u32, length:u32).
type leaseGrant struct {
	LeaseID    uint16
	Count      uint16
	TotalBytes uint32
	Extents    [MaxExtentsPerGrant]LeaseExtent
}

func (g *leaseGrant) validate() error {
	if g.Count == 0 || g.Count > MaxExtentsPerGrant {
		return errors.New("rdma: invalid grant extent count")
	}
	var total uint32 // <= 16 * 1 MiB
	for _, e := range g.Extents[:g.Count] {
		if e.Length == 0 || e.Length > maxLeaseExtentBytes || e.RAddr > ^uint64(0)-uint64(e.Length-1) {
			return errors.New("rdma: invalid lease extent")
		}
		total += e.Length
	}
	if total != g.TotalBytes {
		return errors.New("rdma: inconsistent grant total")
	}
	return nil
}

func (g *leaseGrant) encode(dst []byte) (int, error) {
	if err := g.validate(); err != nil {
		return 0, err
	}
	n := leaseHeaderSize + int(g.Count)*leaseExtentSize
	if len(dst) < n {
		return 0, errors.New("rdma: short grant buffer")
	}
	binary.BigEndian.PutUint16(dst[:2], g.LeaseID)
	binary.BigEndian.PutUint16(dst[2:4], g.Count)
	binary.BigEndian.PutUint32(dst[4:8], g.TotalBytes)
	binary.BigEndian.PutUint64(dst[8:16], 0)
	b := dst[leaseHeaderSize:n]
	for _, e := range g.Extents[:g.Count] {
		binary.BigEndian.PutUint64(b[:8], e.RAddr)
		binary.BigEndian.PutUint32(b[8:12], e.RKey)
		binary.BigEndian.PutUint32(b[12:16], e.Length)
		b = b[leaseExtentSize:]
	}
	return n, nil
}

func decodeLeaseGrant(b []byte) (leaseGrant, error) {
	if len(b) < leaseHeaderSize || binary.BigEndian.Uint64(b[8:16]) != 0 {
		return leaseGrant{}, errors.New("rdma: invalid lease grant header")
	}
	count := binary.BigEndian.Uint16(b[2:4])
	if count > MaxExtentsPerGrant || len(b) != leaseHeaderSize+int(count)*leaseExtentSize {
		return leaseGrant{}, errors.New("rdma: invalid lease grant length")
	}
	g := leaseGrant{LeaseID: binary.BigEndian.Uint16(b[:2]), Count: count, TotalBytes: binary.BigEndian.Uint32(b[4:8])}
	b = b[leaseHeaderSize:]
	for i := range g.Extents[:count] {
		g.Extents[i] = LeaseExtent{
			RAddr:  binary.BigEndian.Uint64(b[:8]),
			RKey:   binary.BigEndian.Uint32(b[8:12]),
			Length: binary.BigEndian.Uint32(b[12:16]),
		}
		b = b[leaseExtentSize:]
	}
	if err := g.validate(); err != nil {
		return leaseGrant{}, err
	}
	return g, nil
}
