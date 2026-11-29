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

//go:build linux

package rdma

import "golang.org/x/sys/unix"

func openKernelQueue() (int, error) { return unix.EpollCreate1(unix.EPOLL_CLOEXEC) }

func addKernelFD(queue, fd int, hupOnly bool) error {
	events := uint32(unix.EPOLLIN)
	if hupOnly {
		events = unix.EPOLLRDHUP
	} // HUP and ERR are always reported.
	event := unix.EpollEvent{Fd: int32(fd), Events: events}
	return unix.EpollCtl(queue, unix.EPOLL_CTL_ADD, fd, &event)
}

func removeKernelFD(queue, fd int) error { return unix.EpollCtl(queue, unix.EPOLL_CTL_DEL, fd, nil) }

func waitKernelFDs(queue int, out *[maxFDEvents]fdReady) (int, error) {
	var events [maxFDEvents]unix.EpollEvent
	n, err := unix.EpollWait(queue, events[:], -1)
	if err != nil {
		return 0, err
	}
	for i, e := range events[:n] {
		out[i] = fdReady{fd: int(e.Fd), hup: e.Events&(unix.EPOLLERR|unix.EPOLLHUP|unix.EPOLLRDHUP) != 0}
	}
	return n, nil
}
