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

package rdma

import (
	"errors"
	"testing"

	"github.com/cloudwego/netpoll"
)

func TestRDMABackendError(t *testing.T) {
	if !errors.Is(errBackendUnavailable, netpoll.ErrUnsupported) {
		t.Fatal(errBackendUnavailable)
	}
	if errors.Is(ErrPoolBusy, netpoll.ErrConnClosed) {
		t.Fatal("pool exhaustion must be retryable")
	}
}
