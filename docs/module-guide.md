# Netpoll 模块详解

本文档逐模块分析 netpoll 的核心实现，涵盖 Go 语言知识点和设计原理。

---

## 目录

1. [connection_lock.go — 锁/状态机](#1-connection_lockgo--锁状态机)
2. [fd_operator.go — 文件描述符操作器](#2-fd_operatorgo--文件描述符操作器)
3. [poll_default_bsd.go — kqueue 事件轮询](#3-poll_default_bsdgo--kqueue-事件轮询)
4. [nocopy_linkbuffer.go — 零拷贝缓冲区](#4-nocopy_linkbuffergo--零拷贝缓冲区)
5. [connection_onevent.go — 连接事件处理](#5-connection_oneventgo--连接事件处理)
6. [connection_errors.go — 错误处理](#6-connection_errorsgo--错误处理)
7. [net_dialer.go + net_tcpsock.go — 客户端拨号](#7-net_dialergo--net_tcpsockgo--客户端拨号)
8. [internal/runner/runner.go — Goroutine 池](#8-internalrunnerrunnergo--goroutine-池)
9. [mux/shard_queue.go — 分片写队列](#9-muxshard_queuego--分片写队列)
10. [端到端数据流总结](#10-端到端数据流总结)
11. [Go 语言知识点速查表](#11-go-语言知识点速查表)

---

## 1. connection_lock.go — 锁/状态机

**代码量**：约 90 行
**核心职责**：通过 atomic CAS 实现无锁的连接状态管理

### 1.1 类型定义与枚举

```go
type who = int32    // 类型别名（用 = ，和 int32 完全等价）

const (
    none who = iota   // 0 — 没人关闭
    user              // 1 — 用户代码关闭
    poller            // 2 — poller 检测到对端关闭
)
```

- `type who = int32` 是**类型别名**（type alias），`who` 和 `int32` 是同一个类型
- 如果写成 `type who int32`（没有 `=`），则是**自定义类型**，和 int32 是不同类型
- `iota` 是 Go 的常量生成器，在 `const()` 块中每行自动 +1

### 1.2 锁的 key 定义

```go
type key int32

const (
    closing key = iota    // 0 — 关闭锁
    connecting            // 1 — 连接建立锁
    processing            // 2 — OnRequest 处理锁
    flushing              // 3 — 写缓冲区锁
    total                 // 4 — 锁的总数（必须在最后）
)
```

每个 connection 有 4 把"锁"，保护不同操作互斥：
- `closing` — 保证只有一方（user 或 poller）能关闭连接
- `connecting` — 保证 OnConnect 只执行一次
- `processing` — 保证 OnRequest 串行执行
- `flushing` — 保证写入操作互斥

### 1.3 locker 结构体

```go
type locker struct {
    keychain [total]int32   // 数组，长度为 4，每个元素对应一把锁
    // 0=未锁定, 1=已锁定, 2=已停止
}
```

`[total]int32` 是**固定长度数组**（不是切片）。Go 中数组长度是类型的一部分。

### 1.4 核心方法

```go
// 尝试用指定的"谁"来关闭连接（CAS）
func (l *locker) closeBy(w who) (success bool) {
    return atomic.CompareAndSwapInt32(&l.keychain[closing], 0, w)
}

// 加锁：CAS 把 0 改为 1
func (l *locker) lock(k key) (success bool) {
    return atomic.CompareAndSwapInt32(&l.keychain[k], 0, 1)
}

// 解锁：直接设为 0
func (l *locker) unlock(k key) {
    atomic.StoreInt32(&l.keychain[k], 0)
}

// 停止：把 0 改为 2，自旋等待
func (l *locker) stop(k key) {
    for !atomic.CompareAndSwapInt32(&l.keychain[k], 0, 2) &&
        atomic.LoadInt32(&l.keychain[k]) != 2 {
        runtime.Gosched()
    }
}
```

### 1.5 状态转换

```
keychain[closing]:    0(none) → CAS → 1(user) 或 2(poller)    // 不可逆
keychain[connecting]: 0 → 1(锁定) → 0(解锁)                   // OnConnect 完成后解锁
keychain[processing]: 0 → 1(锁定) → 0(解锁)                   // OnRequest 循环中反复加解锁
keychain[flushing]:   0 → 1(锁定) → 0(解锁)                   // 每次 Flush 时加锁
```

### 1.6 并发场景示例

```
poller 线程: closeBy(poller)  → CAS closing: 0→2  ✓
用户线程:   lock(processing)  → 已经持有，继续跑 OnRequest
用户线程:   OnRequest 退出后检查 status(closing)==2
用户线程:   closeCallback()   → 执行清理

或者：
用户线程:   conn.Close() → closeBy(user)  → CAS closing: 0→1  ✓
poller 线程: closeBy(poller) → CAS closing: 0→2  ✗ (已经是1) → 放弃
```

---

## 2. fd_operator.go — 文件描述符操作器

**代码量**：约 104 行
**核心职责**：将文件描述符与 poller 事件系统桥接

### 2.1 结构体

```go
type FDOperator struct {
    FD int                              // 文件描述符

    OnRead  func(p Poll) error          // fd 可读时调用
    OnWrite func(p Poll) error          // fd 可写时调用
    OnHup   func(p Poll) error          // fd 挂断时调用

    Inputs   func(vs [][]byte) (rs [][]byte)       // 获取读 buffer
    InputAck func(n int) (err error)                // 确认读取完成
    Outputs  func(vs [][]byte) (rs [][]byte, supportZeroCopy bool)
    OutputAck func(n int) (err error)               // 确认写入完成

    poll     Poll              // 注册在哪个 poller 上
    detached int32             // 防止重复 detach
    next     *FDOperator       // 缓存池链表
    state    int32             // CAS: 0(unused) 1(inuse) 2(do-done)
    index    int32             // 缓存池索引
}
```

- 函数字段（如 `OnRead`）相当于 C++ 的函数指针/回调
- 大写字段 = 公开，小写 = 私有（包内访问）

### 2.2 两种使用模式

**Listener operator（Accept 新连接）**：设置 `OnRead`，不设 `Inputs/InputAck`
**Connection operator（收发数据）**：设置 `Inputs/InputAck/Outputs/OutputAck`，不设 `OnRead`

### 2.3 CAS 状态机

```
operatorCache 分配
      │
      ▼
 unused(0)
      │
 Control(PollReadable) 注册
      │
      ▼
 inuse(1) ←────────────────┐
      │                     │
 poller 检测到事件          │
      │                     │
 do() CAS: 1→2             │
      │                     │
 执行回调                   │
      │                     │
 done() Store: 2→1 ────────┘
      │
 Control(PollDetach)
      │
      ▼
 unused(0) → operatorCache 归还
```

### 2.4 防重复 detach

```go
func (op *FDOperator) Control(event PollEvent) error {
    if event == PollDetach && atomic.AddInt32(&op.detached, 1) > 1 {
        return nil  // 第二次 detach 直接忽略
    }
    return op.poll.Control(op, event)
}
```

`atomic.AddInt32` 返回递增后的值：第一次 `0→1` 继续，第二次 `1→2` 跳过。

---

## 3. poll_default_bsd.go — kqueue 事件轮询

**代码量**：约 200 行
**核心职责**：通过 kqueue 实现 macOS/BSD 的 I/O 事件监听和分发

### 3.1 创建 Poll

```go
func openDefaultPoll() (*defaultPoll, error) {
    p, err := syscall.Kqueue()    // 创建 kqueue 实例
    // 注册 EVFILT_USER 事件用于 Trigger() 主动唤醒
    syscall.Kevent(l.fd, []syscall.Kevent_t{{
        Ident:  0,
        Filter: syscall.EVFILT_USER,
        Flags:  syscall.EV_ADD | syscall.EV_CLEAR,
    }}, nil, nil)
}
```

### 3.2 结构体

```go
type defaultPoll struct {
    fd      int              // kqueue 文件描述符
    trigger uint32           // 防重复触发
    m       sync.Map         // fd→operator 映射（仅 race 模式）
    opcache *operatorCache   // FDOperator 缓存池
    hups    []func(p Poll) error  // 待执行的 Hup 回调列表
}
```

`sync.Map` 是并发安全的 map，普通 `map` 并发读写会 panic。

### 3.3 Wait() 主循环

```
for {
    Kevent() 阻塞等待事件
        │
    for 每个事件:
        │
        ├─ operator.do()  CAS: 1→2 锁定
        │
        ├─ READ 事件:
        │   ├─ OnRead != nil → Accept 路径（Listener）
        │   └─ Inputs → readv → InputAck（Connection 零拷贝读取）
        │
        ├─ HUP 事件:
        │   ├─ 有残留数据 → readall 先读完
        │   └─ appendHup（加入待关闭列表，不立即执行）
        │
        ├─ WRITE 事件:
        │   ├─ OnWrite != nil → Dialer 通知
        │   └─ Outputs → sendmsg → OutputAck（Connection 发送）
        │
        └─ operator.done()  CAS: 2→1 解锁

    onhups()     // 批量执行 Hup 回调
    opcache.free() // 回收 FDOperator
}
```

### 3.4 Hup 延迟执行设计

`appendHup` 只加入列表，等所有事件处理完才批量执行。这样 Hup 回调不会阻塞其他 fd 的事件处理。

---

## 4. nocopy_linkbuffer.go — 零拷贝缓冲区

**代码量**：约 960 行
**核心职责**：基于链表的零拷贝读写缓冲区，所有数据的存储和流转核心

### 4.1 链表节点

```go
type linkBufferNode struct {
    buf    []byte          // 底层数据 buffer
    off    int             // 读偏移
    malloc int             // 写偏移
    refer  int32           // 引用计数
    mode   uint8           // 标志位（flagUnmanaged | flagReadExposed）
    origin *linkBufferNode // 引用的原始节点
    next   *linkBufferNode // 下一个节点
}
```

一个节点的内部布局：

```
              buf ([]byte)
┌────┬────┬────┬────┬────┬────┬────┬────┐
│    │    │    │    │    │    │    │    │
└────┴────┴────┴────┴────┴────┴────┴────┘
 ↑              ↑              ↑           ↑
 0             off           malloc       cap

已释放        可读数据        空闲空间
```

### 4.2 四指针模型

```go
type UnsafeLinkBuffer struct {
    length     int64            // 可读数据总长度（原子操作）
    mallocSize int              // 已 Malloc 未 Flush 字节数
    head  *linkBufferNode      // 链表头（释放起点）
    read  *linkBufferNode      // 读指针
    flush *linkBufferNode      // malloc/read 分界
    write *linkBufferNode      // 写指针尾部
    caches    [][]byte         // 跨节点 Next 的临时 buffer
    cachePeek []byte           // Peek 复用 buffer
}
```

```
head → [N0] → [N1] → [N2] → [N3] → [N4] → nil
               ↑       ↑       ↑       ↑
              read    flush   write

head→read:   已读完，可 Release 释放
read→flush:  可读数据（Next/Peek 读取）
flush→write: 已 Malloc 未 Flush（用户在填充）
write 之后:  空闲节点
```

### 4.3 book + bookAck（poller 读取路径）

**book()**：为 readv 分配目标 buffer
```
write 节点空闲空间 > bookSize:
┌──────────────────────────────────────────┐
│  已有数据  │   返回 8KB 给 readv 写入    │ 空闲 │
└──────────────────────────────────────────┘
```

**bookAck(n)**：确认读取完成，把 n 字节标记为可读
```
bookAck 前: write → [N: buf.len=0, malloc=0, cap=8KB]
bookAck(4096):      [N: buf.len=4096, malloc=4096]
                            ↑ 现在这 4096 字节可读了
```

自适应大小：读满 bookSize 就翻倍（8KB→16KB→...最大 8MB）

### 4.4 Next(n)（用户读取路径）

**单节点（零拷贝）**：直接返回 `buf[off:off+n]`，无内存拷贝
**多节点**：分配新 buffer，从多个节点 copy 数据合并

### 4.5 Malloc + Flush（用户写入路径）

两步写设计：
1. `Malloc(n)` 返回 buffer 引用让用户填充
2. `Flush()` 把 `buf.len` 扩展到 `malloc`，数据从"待写"变成"可读"

```
Malloc(6144) 后:
write → [N3 满] → [N5: buf.len=0, malloc=6144]
                     ↑ 不可读！malloc 区还没"确认"

Flush() 后:
write → [N5: buf.len=6144, malloc=6144]
          ↑ 现在 6KB 变成可读数据
```

### 4.6 GetBytes（poller 发送路径）

返回 `[][]byte`，每个元素指向一个节点的可读部分，传给 `sendmsg` 的 scatter/gather I/O，零拷贝发送。

### 4.7 Slice 零拷贝子 Reader

通过 `Refer` 创建影子节点引用原节点的 buffer，引用计数 +1：
```
Slice 前: [N2: refer=1, origin=nil]
Refer 后: [N2: refer=2] ← 原始节点
          [S: origin→N2] ← 影子节点（返回给用户）
S.Release(): N2.refer 2→1（不释放内存）
N2.Release(): N2.refer 1→0（真正释放内存）
```

### 4.8 Release 释放流程

```go
// 释放 head→read 之间的节点
for b.head != b.read {
    node := b.head
    b.head = b.head.next
    node.Release()  // refer -1，为 0 时回收
}
// 释放临时 buffer
for i := range b.caches { free(b.caches[i]) }
```

节点 Release：
```go
func (node *linkBufferNode) Release() {
    if node.origin != nil { node.origin.Release() }
    if atomic.AddInt32(&node.refer, -1) == 0 {
        if node.reusable() { free(node.buf) }
        node.buf, node.origin, node.next = nil, nil, nil
        linkedPool.Put(node)
    }
}
```

三层内存复用：
```
sync.Pool (linkedPool)  → 复用节点结构体
mcache (malloc/free)    → 复用 ≤8MB 的 []byte 底层数组
dirtmake                → >8MB 大块让 GC 管理
```

---

## 5. connection_onevent.go — 连接事件处理

**代码量**：约 300 行
**核心职责**：连接从建立到销毁的完整生命周期管理

### 5.1 onEvent 结构体

```go
type onEvent struct {
    ctx                  context.Context
    onConnectCallback    atomic.Value    // 存储 OnConnect 函数
    onDisconnectCallback atomic.Value    // 存储 OnDisconnect 函数
    onRequestCallback    atomic.Value    // 存储 OnRequest 函数
    closeCallbacks       atomic.Value    // 存储 *callbackNode 链表
}
```

`atomic.Value` 无锁原子存储，适合"写一次读多次"场景。

### 5.2 连接生命周期

```
OnPrepare → OnConnect → OnRequest(重复串行) → OnDisconnect → CloseCallback
```

### 5.3 onPrepare — 连接初始化

```go
func (c *connection) onPrepare(opts *options) (err error) {
    // 设置回调、超时
    // 调用用户 OnPrepare（此时连接未注册到 poller）
    // register() → Control(PollReadable) → 注册到 kqueue/epoll
}
```

### 5.4 onProcess — 核心任务调度

```go
func (c *connection) onProcess(onConnect, onRequest) (processed bool) {
    if !c.lock(processing) { return false }  // 保证串行

    task := func() {
        // 1. 先执行 OnConnect
        // 2. 循环执行 OnRequest 直到数据读完/连接关闭
        // 3. 双重检查：释放锁后可能又有新数据或关闭事件
        //    goto START 重新处理
        c.unlock(processing)
    }

    runner.RunTask(c.ctx, task)  // 提交到 goroutine 池
    return true
}
```

**OnRequest 循环**：
```
START:
  if data > 0: onRequest()
  for {
      if closed || no callback || no data: break
      onRequest()
  }
  if closed: closeCallback()
  unlock(processing)
  // 双重检查
  if closing && lock(processing): closeCallback()
  if data > 0 && lock(processing): goto START
```

### 5.5 inputs/inputAck — poller 读取回调

```go
func (c *connection) inputs(vs [][]byte) [][]byte {
    vs[0] = c.inputBuffer.book(c.bookSize, c.maxSize)
    return vs[:1]
}

func (c *connection) inputAck(n int) error {
    // 自适应 bookSize：读满就翻倍
    if n == c.bookSize && c.bookSize < mallocMax {
        c.bookSize <<= 1
    }
    length, _ := c.inputBuffer.bookAck(n)
    if length == n { c.onRequest() }  // 首次到达新数据
    if needTrigger { c.triggerRead(nil) }  // 唤醒 waitRead
}
```

### 5.6 关闭路径

**poller 关闭（onHup）**：
```
closeBy(poller) → triggerRead(ErrEOF) → onDisconnect → closeCallback
```

**用户关闭（onClose）**：
```
closeBy(user) → triggerRead(ErrConnClosed) → closeCallback(needDetach=true)
```

closeCallback 会获取 processing 锁，确保 OnRequest 退出后才清理。

---

## 6. connection_errors.go — 错误处理

**代码量**：约 120 行

### 6.1 自定义错误码

```go
const (
    ErrConnClosed      = syscall.Errno(0x101)
    ErrReadTimeout     = syscall.Errno(0x102)
    ErrDialTimeout     = syscall.Errno(0x103)
    ErrDialNoDeadline  = syscall.Errno(0x104)
    ErrUnsupported     = syscall.Errno(0x105)
    ErrEOF             = syscall.Errno(0x106)
    ErrWriteTimeout    = syscall.Errno(0x107)
    ErrConcurrentAccess = syscall.Errno(0x108)
)
```

范围 0x100-0x1FF 不和系统错误冲突。

### 6.2 exception 结构体

```go
var _ net.Error = (*exception)(nil)  // 编译时接口检查

type exception struct {
    no     syscall.Errno
    suffix string
}

func (e *exception) Error() string { ... }   // error 接口
func (e *exception) Is(target error) bool { ... }  // errors.Is 支持
func (e *exception) Unwrap() error { ... }   // errors.Unwrap 支持
func (e *exception) Timeout() bool { ... }   // net.Error 接口
```

- `var _ Type = (*Impl)(nil)` 编译时验证接口实现
- `Is()` 支持 `errors.Is()` 链式比较
- `Unwrap()` 返回被包装的内部错误
- 错误信息用 `errnos[no & 0xFF]` 数组按索引查找

### 6.3 Exception 包装函数

```go
func Exception(err error, suffix string) error {
    no, ok := err.(syscall.Errno)  // 类型断言
    if !ok {
        return fmt.Errorf("%s %s", err.Error(), suffix)
    }
    return &exception{no: no, suffix: suffix}
}
```

---

## 7. net_dialer.go + net_tcpsock.go — 客户端拨号

### 7.1 DialConnection 流程

```
DialConnection(network, address, timeout)
  → context.WithTimeout(timeout)
  → dialTCP(ctx, network, address)
    → DNS 解析 → 遍历 IP 地址
    → DialTCP(ctx, "tcp", nil, tcpAddr)
      → internetSocket() → syscall.Socket() + Connect()
      → 防自连接检查（Linux 内核已知问题）
      → newTCPConnection(conn)
        → connection.init(conn, nil)
          → 创建 FDOperator、LinkBuffer
          → onPrepare → register() → 注册到 poller
```

### 7.2 TCPConnection 结构体嵌入

```go
type TCPConnection struct {
    connection   // 匿名嵌入，自动继承所有方法
}
```

### 7.3 context.WithTimeout + defer cancel()

```go
ctx := context.Background()
if timeout > 0 {
    subCtx, cancel := context.WithTimeout(ctx, timeout)
    defer cancel()  // 必须！释放 context 内部资源
    ctx = subCtx
}
```

---

## 8. internal/runner/runner.go — Goroutine 池

**代码量**：约 58 行

### 8.1 函数变量实现策略模式

```go
var RunTask func(ctx context.Context, f func())
```

运行时可替换，所有异步执行都调用 `runner.RunTask(ctx, task)`。

### 8.2 init() 自动初始化

```go
func init() {
    if yes, _ := strconv.ParseBool(os.Getenv("USE_CLOUDWEGO_GOPOOL")); yes {
        RunTask = cgopool.CtxGo
    } else {
        RunTask = bgopool.CtxGo  // 默认
    }
}
```

三种运行模式：
1. **ByteDance gopool**（默认）— 复用 goroutine 栈
2. **CloudWeGo gopool**（`USE_CLOUDWEGO_GOPOOL=1`）
3. **原生 `go f()`**（`UseGoRunTask()`）— 最简单

### 8.3 包导入别名

```go
import (
    bgopool "github.com/bytedance/gopkg/util/gopool"
    cgopool "github.com/cloudwego/gopkg/concurrency/gopool"
)
```

两个同名包用别名区分。

---

## 9. mux/shard_queue.go — 分片写队列

**代码量**：约 210 行
**核心职责**：多 goroutine 并发写同一连接时的高效合并发送

### 9.1 分片锁减少竞争

```go
type ShardQueue struct {
    conn    netpoll.Connection
    getters [][]WriterGetter  // 分片数组（默认 GOMAXPROCS 个）
    swap    []WriterGetter    // 交换缓冲区
    locks   []int32           // 每个分片一把 CAS 锁
}
```

不同 goroutine 写不同分片不竞争，只有同一分片才等待。

### 9.2 Add 操作

```go
func (q *ShardQueue) Add(gts ...WriterGetter) {
    shard := atomic.AddInt32(&q.idx, 1) % q.size  // 轮询选分片
    q.lock(shard)
    trigger := len(q.getters[shard]) == 0  // 空变非空？
    q.getters[shard] = append(q.getters[shard], gts...)
    q.unlock(shard)
    if trigger { q.triggering(shard) }
}
```

`WriterGetter` 是惰性求值函数，只在真正发送时调用。

### 9.3 交换缓冲区技巧

```go
// 加锁只交换指针（极短），处理在无锁状态下进行
q.lock(shared)
tmp := q.getters[shared]
q.getters[shared] = q.swap[:0]  // 清空
q.swap = tmp                     // swap 拿走数据
q.unlock(shared)
q.deal(q.swap)  // 处理数据
q.flush()       // 一次性 Flush 合并的数据
```

### 9.4 完整数据流

```
goroutine A: Add(getter1) → shard[3] → trigger
goroutine B: Add(getter2) → shard[3] → 不 trigger
goroutine C: Add(getter3) → shard[7] → trigger
                    │
              foreach (goroutine 池)
                    │
     swap shard[3] + swap shard[7]
     deal: writer.Append(buf1) + writer.Append(buf2) + writer.Append(buf3)
     Flush() → 一次 sendmsg 发送所有数据
```

---

## 10. 端到端数据流总结

### 服务端启动

```
NewEventLoop(onRequest, options...)
  → eventLoop.Serve(listener)
    → ConvertListener → 提取 fd
    → server.Run() → 创建 FDOperator，绑定 listener fd
    → Control(PollReadable) → 注册到 kqueue/epoll
    → waitQuit() 阻塞等待
```

### 新连接到达

```
poller.Wait() 检测到 listener fd 可读
  → server.OnRead → Accept
  → server.onAccept
    → new(connection).init(conn, opts)
      → initNetFD、initFDOperator、initFinalizer
      → onPrepare → 设置回调、register()
    → onConnect() → 异步执行（goroutine 池）
```

### 数据读取

```
poller: EVFILT_READ → operator.do()
  → Inputs → inputBuffer.book(8KB) → 返回空闲 buffer
  → readv(fd, bs) → 内核直接写入 LinkBuffer 节点（零拷贝）
  → InputAck(n) → bookAck → 标记可读 → onRequest()

onRequest → onProcess（goroutine 池）
  → lock(processing)
  → 循环：Reader.Next(n) → waitRead（不够就阻塞等 readTrigger）
  → unlock(processing)
```

### 数据写入

```
用户: Malloc(n) → 填充 → Flush()
  → Flush: sendmsg 直接发
  → 写不完: Control(PollR2RW) → 等写事件
  → poller: EVFILT_WRITE → Outputs → sendmsg → OutputAck
  → 写完: rw2r() → 取消写监听 → triggerWrite 唤醒
```

### 连接关闭

```
poller 检测到 EOF:
  closeBy(poller) → triggerRead(ErrEOF)
  → onDisconnect → closeCallback
  → 释放 buffer、归还 FDOperator、关闭 fd

用户调用 Close():
  closeBy(user) → triggerRead(ErrConnClosed)
  → closeCallback(needDetach=true) → PollDetach + 清理
```

### 完整架构图

```
┌──────────────────────────────────────────────────────────┐
│                        用户代码                           │
│   OnRequest(ctx, conn) {                                 │
│     data := conn.Reader().Next(n)                        │
│     buf := conn.Writer().Malloc(m)                       │
│     conn.Writer().Flush()                                │
│   }                                                      │
└────────────┬───────────────────────────┬─────────────────┘
             │ 读取                       │ 写入
             ▼                           ▼
┌────────────────────┐      ┌─────────────────────┐
│   inputBuffer      │      │   outputBuffer      │
│   (LinkBuffer)     │      │   (LinkBuffer)      │
└────────┬───────────┘      └──────────┬──────────┘
         │ readv                       │ sendmsg
         ▼                            ▼
┌──────────────────────────────────────────────────────┐
│                  Poller (kqueue/epoll)                │
│  for { Kevent/EpollWait } → 分发 READ/WRITE/HUP 事件  │
│                                                      │
│  operator.do() → 处理 → operator.done()              │
└──────────────────────────┬───────────────────────────┘
                           │ syscall
                           ▼
                    ┌──────────────┐
                    │   OS Kernel  │
                    │  socket fd   │
                    └──────────────┘
```

---

## 11. Go 语言知识点速查表

| 概念 | 示例 | 出现模块 |
|------|------|---------|
| 类型别名 | `type who = int32` | connection_lock |
| 自定义类型 | `type key int32` | connection_lock |
| iota 枚举 | `const ( A = iota; B; C )` | connection_lock |
| 固定数组 | `[4]int32` | connection_lock |
| atomic CAS | `CompareAndSwapInt32(&v, old, new)` | connection_lock, fd_operator |
| atomic Load/Store | `LoadInt32`, `StoreInt32` | 多处 |
| 指针接收者 | `func (l *locker) lock()` | 多处 |
| 函数字段 | `OnRead func(p Poll) error` | fd_operator |
| 多返回值 | `(value, error)` | 多处 |
| sync.Pool | `linkedPool.Get()` / `.Put()` | nocopy_linkbuffer |
| 切片三索引 | `buf[off:end:cap]` | nocopy_linkbuffer |
| copy 内置 | `copy(dst, src)` | nocopy_linkbuffer |
| defer | `defer cancel()` | 多处 |
| atomic.Value | `Store(value)` / `Load()` | connection_onevent |
| context | `Background()`, `WithTimeout()` | connection_onevent, dialer |
| 类型断言 | `val, ok := x.(T)` | connection_onevent, errors |
| 接口检查 | `var _ I = (*T)(nil)` | connection_errors |
| errors.Is/Unwrap | 自定义 `Is()` 和 `Unwrap()` | connection_errors |
| init() | `func init() { ... }` | runner |
| go 关键字 | `go f()` | runner |
| 包导入别名 | `import bgopool "..."` | runner |
| 可变参数 | `func Add(gts ...T)` | shard_queue |
| internal 包 | `internal/runner` 只允许父包导入 | runner |
| select | `select { case <-ch: ... default: }` | dialer |
| 结构体嵌入 | `type T struct { connection }` | tcpsock |
| unsafe.Pointer | 绕过类型安全 | poll, linkbuffer |
| 位运算 | `&` 与, `|` 或, `&^` 清除 | poll, linkbuffer |
| goto | `goto START` | connection_onevent |
| sync.Map | 并发安全 map | poll |
| runtime.Gosched | 让出 CPU 时间片 | connection_lock, shard_queue |
