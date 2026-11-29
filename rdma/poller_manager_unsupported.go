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

//go:build !(linux || darwin || dragonfly || freebsd || netbsd || openbsd)

package rdma

// Manager preserves the RDMA API on platforms without a supported event poller.
type Manager struct{}

// NewManager returns an error matching netpoll.ErrUnsupported on these
// platforms, including when a custom verbs backend is provided.
func NewManager(Config) (*Manager, error) { return nil, errBackendUnavailable }

// Close succeeds because no resources were opened.
func (*Manager) Close() error { return nil }

// Stats returns zero counters for the inactive manager.
func (*Manager) Stats() StatsSnapshot { return StatsSnapshot{} }
