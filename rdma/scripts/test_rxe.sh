#!/usr/bin/env bash
# Copyright 2026 CloudWeGo Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

usage() {
    cat <<'HELP'
用法
  rdma/scripts/test_rxe.sh
  rdma/scripts/test_rxe.sh --create-rxe <有本地 IP 的网卡>

默认使用现有 RoCEv2 端口。NETPOLL_RDMA_DEVICE、NETPOLL_RDMA_PORT、
NETPOLL_RDMA_IP 可限定设备、端口及 OOB 监听 IP。测试默认自动匹配 IPv4
地址和 IPv4-mapped GID，也支持端口的 IPv6 GID。单机运行两个独立 Manager。

--create-rxe 在指定网卡上创建临时 RXE 设备，需要 iproute2、modprobe 和
网络管理权限。脚本退出时删除该设备。已有 RXE 的网卡请直接使用默认模式。

需要 Linux、Go、C 编译器、libibverbs 开发包及可访问的 /dev/infiniband。
c=256 的混合流量测试会同时注册两个池，请为测试账号提供足够 memlock
和文件描述符额度。微基准可通过 NETPOLL_RDMA_BENCHTIME 调节（默认 1s）。
HELP
}

die() { echo "$*" >&2; exit 1; }
iface=
case "$#" in
    0) ;;
    1) if [[ $1 == --help || $1 == -h ]]; then usage; exit 0; else usage >&2; exit 2; fi ;;
    2) [[ $1 == --create-rxe && -n $2 ]] || { usage >&2; exit 2; }; iface=$2 ;;
    *) usage >&2; exit 2 ;;
esac
[[ $(uname -s) == Linux ]] || die "该脚本需要 Linux、libibverbs 和 RoCEv2 端口。"
command -v go >/dev/null || die "缺少 go。"
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.."
[[ $(go env GOOS) == linux && $(go env GOARCH) == "$(go env GOHOSTARCH)" ]] ||
    die "请使用当前 Linux 主机的原生 GOOS/GOARCH 运行验收。"

created=
priv=()
cleanup() {
    if [[ -n $created ]]; then "${priv[@]}" rdma link delete "$created"; fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if [[ -n $iface ]]; then
    command -v rdma >/dev/null || die "缺少 rdma，请安装 iproute2。"
    command -v modprobe >/dev/null || die "缺少 modprobe，请安装 kmod。"
    [[ -d /sys/class/net/$iface && $iface != */* ]] || die "网卡不存在: $iface"
    [[ -z ${NETPOLL_RDMA_DEVICE:-} ]] || die "--create-rxe 已自动选择新设备，请取消 NETPOLL_RDMA_DEVICE。"
    if (( EUID != 0 )); then priv=(sudo); fi
    "${priv[@]}" modprobe rdma_rxe
    name=np_rxe_$$
    "${priv[@]}" rdma link add "$name" type rxe netdev "$iface"
    created=$name
    export NETPOLL_RDMA_DEVICE=$created
    # Kernel GID updates may complete after rdma link add returns.
    for ((i=0; i<50; i++)); do
        if grep -qsFx 'RoCE v2' "/sys/class/infiniband/$name"/ports/*/gid_attrs/types/*; then break; fi
        sleep 0.1
    done
fi

export CGO_ENABLED=1 NETPOLL_RDMA_REQUIRED=1
# Raise only this process's soft limits to the already authorized hard limits.
ulimit -S -l "$(ulimit -H -l)"
ulimit -S -n "$(ulimit -H -n)"
echo "主机 $(uname -srmo)，$(go version)，memlock $(ulimit -l) KiB，nofile $(ulimit -n)"
go test -tags rdma -v -race -run . -count=1 -timeout 15m ./rdma/...
go test -tags rdma -run '^$' -bench '^BenchmarkNativeEcho$' -benchmem \
    -benchtime "${NETPOLL_RDMA_BENCHTIME:-1s}" -count=1 -timeout 15m ./rdma
