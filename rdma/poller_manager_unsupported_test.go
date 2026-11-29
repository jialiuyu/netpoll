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

package rdma_test

import (
	"errors"
	"testing"

	"github.com/cloudwego/netpoll"
	"github.com/cloudwego/netpoll/rdma"
)

// Compile against the public API the same way a cross-platform caller does.
func TestManagerUnsupportedPlatform(t *testing.T) {
	for _, cfg := range []rdma.Config{{}, {Backend: rdma.NewFakeVerbs()}} {
		m, err := rdma.NewManager(cfg)
		if m != nil || !errors.Is(err, netpoll.ErrUnsupported) {
			t.Fatalf("NewManager returned %v, %v", m, err)
		}
	}
	var zero rdma.Manager
	if err := zero.Close(); err != nil {
		t.Fatal(err)
	}
	if got := zero.Stats(); got != (rdma.StatsSnapshot{}) {
		t.Fatalf("unexpected counters: %+v", got)
	}
}
