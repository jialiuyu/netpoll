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

//go:build darwin || dragonfly || freebsd || netbsd || openbsd

package rdma

import (
	"syscall"

	"golang.org/x/sys/unix"
)

func openKernelQueue() (int, error) {
	// Kqueue has no portable atomic close-on-exec flag on these platforms.
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	fd, err := unix.Kqueue()
	if err == nil {
		unix.CloseOnExec(fd)
	}
	return fd, err
}

func changeReadFilter(queue, fd, flags int) error {
	var change [1]unix.Kevent_t
	unix.SetKevent(&change[0], fd, unix.EVFILT_READ, flags)
	_, err := unix.Kevent(queue, change[:], nil, nil)
	return err
}

func addKernelFD(queue, fd int, hupOnly bool) error {
	flags := unix.EV_ADD
	if hupOnly {
		// Preserve unread OOB data. EV_CLEAR reports a transition once,
		// including a later EV_EOF while those bytes remain unread.
		flags |= unix.EV_CLEAR
	}
	return changeReadFilter(queue, fd, flags)
}

func removeKernelFD(queue, fd int) error { return changeReadFilter(queue, fd, unix.EV_DELETE) }

func waitKernelFDs(queue int, out *[maxFDEvents]fdReady) (int, error) {
	var events [maxFDEvents]unix.Kevent_t
	n, err := unix.Kevent(queue, nil, events[:], nil)
	if err != nil {
		return 0, err
	}
	for i, e := range events[:n] {
		out[i] = fdReady{fd: int(e.Ident), hup: e.Flags&(unix.EV_ERROR|unix.EV_EOF) != 0}
	}
	return n, nil
}
