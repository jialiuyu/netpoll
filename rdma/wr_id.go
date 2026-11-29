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

import "errors"

const maxWRGeneration = 1<<15 - 1

// The low word is a BlockID for an RQ entry and a transmit sequence for an SQ entry.
func encodeWRID(isSend bool, gen, connIdx uint16, low uint32) (uint64, error) {
	if gen > maxWRGeneration {
		return 0, errors.New("rdma: wr_id generation exceeds 15 bits")
	}
	id := uint64(gen)<<48 | uint64(connIdx)<<32 | uint64(low)
	if isSend {
		id |= 1 << 63
	}
	return id, nil
}

func decodeWRID(id uint64) (isSend bool, gen, connIdx uint16, low uint32) {
	return id>>63 != 0, uint16(id>>48) & maxWRGeneration, uint16(id >> 32), uint32(id)
}
