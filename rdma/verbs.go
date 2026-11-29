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

import "context"

// VerbsBackend owns the handles it creates. The post methods return the number
// of descriptors accepted, including on error. Once accepted, execution errors
// are reported by CQE even when the work request was unsignaled.
type VerbsBackend interface {
	OpenDevice(name string) (*Device, error)
	CloseDevice(*Device) error
	QueryPort(dev *Device, port uint8) (PortAttr, error)
	QueryGIDs(dev *Device, port uint8) ([]GIDEntry, error)
	AllocPD(*Device) (*PD, error)
	DeallocPD(*PD) error
	RegisterMR(*PD, []byte, AccessFlags) (*MR, error)
	DeregisterMR(*MR) error
	// CreateCQ dedicates the CQ to one poller for polling, notification and
	// event acknowledgment. Native backends should request SINGLE_THREADED
	// when the provider supports it.
	CreateCQ(dev *Device, depth, compVector int) (*CQ, error)
	DestroyCQ(*CQ) error
	CreateQP(pd *PD, cq *CQ, sqDepth, rqDepth int) (*QP, error)
	ModifyQPToInit(qp *QP, port uint8) error
	ModifyQPToRTR(qp *QP, path QPPath) error
	ModifyQPToRTS(qp *QP, psn uint32) error
	ModifyQPToError(*QP) error
	DestroyQP(*QP) error
	PollCQBatch(*CQ, []WC) (int, error)
	PostRecvBatch(*QP, []RecvWRDesc) (int, error)
	PostSendChain(*QP, []SendWRDesc) (int, error)
	ReqNotifyCQ(*CQ) error
	// DrainCompEvents drains a readable completion channel and returns the
	// number of events that must subsequently be acknowledged.
	DrainCompEvents(*CQ) (int, error)
	AckCQEvents(*CQ, int) error
	NextAsyncEvent(context.Context, *Device) (AsyncEvent, error)
}

type Device struct {
	NumCompVectors, MaxCQE, MaxInlineData int
}

type PortAttr struct {
	Active    bool
	ActiveMTU uint8 // Verbs MTU code, matching QPPath.MTU.
	LID       uint16
}

// GIDEntry identifies a port-local GID table slot. QueryGIDs returns a
// snapshot owned by the caller.
type GIDEntry struct {
	Index  int
	GID    [16]byte
	RoCEv2 bool
}

// PD is an opaque protection domain. Handles and capability fields are
// immutable to the caller throughout their lifetime.
type PD struct{ _ byte } // Non-zero size gives each allocated handle a distinct address.

type (
	CQ struct{ FD int } // FD is borrowed for polling. Only DrainCompEvents reads it.
	QP struct{ Number uint32 }
)

type MR struct {
	Addr       uint64
	LKey, RKey uint32
}

type AccessFlags uint8

const (
	AccessLocalWrite AccessFlags = 1 << iota
	AccessRemoteWrite
)

type QPPath struct {
	QPN, PSN uint32
	GID      [16]byte
	LID      uint16
	MTU      uint8
	GIDIndex int
}

type SGE struct {
	Addr         uint64
	LKey, Length uint32
}

type RecvWRDesc struct {
	WRID  uint64
	Local SGE
}

type SendWRDesc struct {
	WRID   uint64
	Opcode WROpcode
	Local  SGE
	// Non-nil Inline replaces Local. Its bytes may be reused when PostSendChain returns.
	Inline        []byte
	RemoteAddr    uint64
	RKey, ImmData uint32
	Signaled      bool
}

type WROpcode uint8

const (
	WRSend WROpcode = iota
	WRSendWithImm
	WRWrite
	WRWriteWithImm
)

type WCOpcode uint8

const (
	WCSend WCOpcode = iota
	WCRDMAWrite
	WCRecv
	WCRecvRDMAWithImm
)

type WCStatus uint8

const (
	WCSuccess WCStatus = iota
	WCLocalLengthErr
	WCLocalProtectionErr
	WCRemoteAccessErr
	RetryExcErr
	RNRRetryExcErr
	WRFlushErr
)

// WC fields, including ImmData, are in host byte order.
type WC struct {
	WRID                  uint64
	QPN, ByteLen, ImmData uint32
	Opcode                WCOpcode
	Status                WCStatus
	WithImm               bool
}

type AsyncEventKind uint8

const (
	EventQPFatal AsyncEventKind = iota
	EventPortErr
	EventCQErr
	EventDeviceFatal
)

type AsyncEvent struct {
	Kind AsyncEventKind
	QP   *QP
	CQ   *CQ
	Port uint8
}
