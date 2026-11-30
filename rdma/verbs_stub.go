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

//go:build !(linux && rdma && cgo)

package rdma

// DefaultVerbsBackend selects the native backend. Simulations explicitly inject NewFakeVerbs.
func DefaultVerbsBackend() (VerbsBackend, error) { return nil, errBackendUnavailable }

// The default handles contain only portable capabilities and identifiers.
type Device struct {
	NumCompVectors, MaxCQE, MaxInlineData int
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

func (*QP) inlineLimit(configured int) int { return configured }

func registerMappedSlab(b VerbsBackend, pd *PD, data []byte, access AccessFlags) (*MR, error) {
	return b.RegisterMR(pd, data, access)
}
