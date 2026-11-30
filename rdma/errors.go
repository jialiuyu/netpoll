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

	"github.com/cloudwego/netpoll"
)

// ErrPoolBusy indicates that no suitable blocks are currently available.
// The requester may retry after outstanding references or DMA complete.
var ErrPoolBusy = errors.New("rdma: MR pool busy")

var errBackendUnavailable = netpoll.Exception(netpoll.ErrUnsupported, "RDMA backend requires Linux, cgo and the rdma build tag")
