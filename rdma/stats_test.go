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
	"reflect"
	"sync/atomic"
	"testing"
)

func TestStatsSnapshot(t *testing.T) {
	var st stats
	counters := reflect.ValueOf(&st).Elem()
	for i := 0; i < counters.NumField(); i++ {
		counters.Field(i).Addr().Interface().(*atomic.Uint64).Store(uint64(i + 1))
	}
	snap := reflect.ValueOf(st.snapshot())
	if snap.NumField() != counters.NumField() {
		t.Fatal("snapshot omitted a counter")
	}
	for i := 0; i < counters.NumField(); i++ {
		name := counters.Type().Field(i).Name
		val := snap.FieldByName(name)
		if !val.IsValid() || val.Uint() != uint64(i+1) {
			t.Fatalf("snapshot field %s", name)
		}
	}
}
