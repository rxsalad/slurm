# cgroup 入门：亲手用命令限制一个进程 <a id="top"></a>

> 本文单独讲 Linux 的 cgroup，不依赖 Slurm、Docker 或任何调度系统。每个例子都是一段可以直接粘贴的命令，在一台普通 Linux 机器上以 root 运行即可。
>
> **实验环境（实测，2026-11-15）**：Ubuntu 24.04，内核 6.8.0-147-generic，systemd 255，cgroup v2，8 核。命令块里的输出都是在这台机器上跑出来的；个别数字（如被限流的次数）每次会略有不同。
>
> **标注**：「实测」= 在上述机器上跑过；「通用」= 来自内核或 systemd 文档的通用知识，本文没有逐条验证；「内核文档」= 来自内核文档 Control Group v2 一页（docs.kernel.org），本文读过原文，没有在本机运行。

<!-- toc:start -->
**目录**

- [速览](#s1)
- [1. cgroup 是什么](#s2)
  - [1.1 一句话和对比](#s3)
  - [1.2 核心概念](#s4)
  - [1.3 v1 与 v2（通用）](#s5)
  - [1.4 常用控制器](#s6)
- [2. 看看你的机器](#s7)
- [3. 基本操作五步](#s8)
- [4. CPU](#s9)
  - [4.1 `cpuset`：限制能用哪些核](#s10)
  - [4.2 `cpu.max`：限制 CPU 时间的上限](#s11)
- [5. 内存](#s12)
- [6. 进程数 `pids`](#s13)
- [7. 层级与继承](#s14)
  - [7.1 子组受父组限制](#s15)
  - [7.2 "内部进程"规则](#s16)
- [8. 设备访问：设备文件、GPU、网卡](#s17)
  - [8.1 设备文件的访问控制](#s18)
  - [8.2 GPU：能控制"能不能用"，控制不了"用多少"](#s19)
  - [8.3 网卡：RDMA 资源个数能限，带宽不能](#s20)
  - [8.4 小结：cgroup 控制器与 GPU、网卡](#s21)
- [9. 用 systemd 更方便](#s22)
- [10. 常见问题](#s23)
- [11. 清理与自检](#s24)
- [12. 进一步](#s25)
<!-- toc:end -->

**安全提示**：这些例子只创建 `/sys/fs/cgroup/demo` 这类临时目录，每个例子结束时自己删除；不会改动系统已有的 cgroup。只在练习用的机器上做，不要在生产机器上随意写 `/sys/fs/cgroup` 下的文件。cgroup 的设置在重启后不保留。

## 速览 <a id="s1"></a>

| # | 要点 |
|---|---|
| 1 | cgroup 是 **Linux 内核**的功能：把进程分组，对**组**限制 CPU、内存、进程数、设备等资源；限制由内核执行 |
| 2 | 操作方式就是**读写文件**：建目录 = 建组，写 `memory.max` 等文件 = 设限，写 PID 到 `cgroup.procs` = 把进程放进组 |
| 3 | 进程**属于**哪个 cgroup 决定它受什么限制；子进程和线程继承父进程的 cgroup；进程可以随时被移到别的 cgroup |
| 4 | 每种资源对应一个**控制器**（`cpuset`、`cpu`、`memory`、`pids`……），要先在父目录启用，子目录才有对应的文件 |
| 5 | 越界的结果不同：CPU 是被**限流/调度不到**；内存是回收，回收不了就 **OOM kill**；进程数是 `fork` 失败；设备是打开被**拒绝** |
| 6 | 限制是**层级**的：子组受父组限制，只改子组的值突破不了父组 |
| 7 | 日常使用推荐 `systemd-run`，它替你完成建组、设限、启动和清理 |
| 8 | **GPU、网卡**：cgroup 能控制"能不能访问"（`devices`）和 RDMA 资源个数（`rdma`），**控制不了 GPU 算力份额和网络带宽**；显存限制要靠较新内核的 `dmem`（需驱动接入）或设备自己的分区机制（8） |

[↑ 返回目录](#top)

## 1. cgroup 是什么 <a id="s2"></a>

[↑ 返回目录](#top)

### 1.1 一句话和对比 <a id="s3"></a>

cgroup（control groups）把一组进程放在一起，对这一组**整体**设置资源上限、统计用量、必要时统一杀掉。和其他限制手段相比：

| 手段 | 作用对象 | 能限制什么 | 局限 |
|---|---|---|---|
| `nice` | 单个进程 | CPU 优先级 | 只是优先级，不是上限 |
| `taskset` | 单个进程 | 能用哪些核 | 进程可以自己改回去 |
| `ulimit` | 单个进程 | 文件数、栈大小等 | 内存限制只对单个进程的地址空间，管不到一组进程 |
| **cgroup** | **一组进程（含其所有后代）** | **CPU 份额/上限/核集合、内存、进程数、IO、设备** | 需要内核支持和相应权限 |

[↑ 返回目录](#top)

### 1.2 核心概念 <a id="s4"></a>

| 概念 | 含义 |
|---|---|
| cgroup | 一个进程组，在文件系统里表现为一个目录 |
| 层级（hierarchy） | cgroup 组成一棵树，子目录是子组；子组的限制不能超过父组 |
| 控制器（controller） | 管一种资源的内核模块，如 `memory`、`cpu` |
| 接口文件 | 目录下的文件，如 `memory.max`、`cpuset.cpus`，读是看状态，写是设限 |
| 进程归属 | 一个进程同一时刻只在树上的一个 cgroup 里 |

[↑ 返回目录](#top)

### 1.3 v1 与 v2（通用） <a id="s5"></a>

cgroup 有两代接口。**v1**每种控制器有自己独立的一棵树；**v2**只有一棵统一的树，所有控制器共用，现在的主流发行版默认用 v2。本机是 v2（见第 2 节，文件系统类型 `cgroup2fs`）。本文只讲 v2。v1 的路径和文件名不同，不能照搬本文的命令。

[↑ 返回目录](#top)

### 1.4 常用控制器 <a id="s6"></a>

| 控制器 | 管什么 | 常用接口文件 | 本文章节 |
|---|---|---|---|
| `cpuset` | 能用哪些核、哪些 NUMA 内存节点 | `cpuset.cpus`、`cpuset.mems` | 4.1 |
| `cpu` | CPU 时间的份额和上限 | `cpu.max`、`cpu.weight` | 4.2 |
| `memory` | 内存用量 | `memory.max`、`memory.high`、`memory.swap.max`、`memory.events` | 5 |
| `pids` | 进程/线程总数 | `pids.max` | 6 |
| `io` | 块设备读写带宽 | `io.max`、`io.weight` | 本文未实验 |
| 设备访问 | 能不能打开某个设备文件 | 没有文件接口，用 eBPF 实现 | 8.1 |
| `rdma` | RDMA 资源个数（HCA 句柄、对象） | `rdma.max` | 8.3 |
| `dmem` | 设备内存区域（较新内核，需驱动接入） | `dmem.max` | 8.2 |

[↑ 返回目录](#top)

## 2. 看看你的机器 <a id="s7"></a>

```bash
echo "文件系统类型: $(stat -fc %T /sys/fs/cgroup)"
echo "内核提供的控制器: $(cat /sys/fs/cgroup/cgroup.controllers)"
echo "根组已向下启用的控制器: $(cat /sys/fs/cgroup/cgroup.subtree_control)"
echo "当前 shell 属于: $(cat /proc/self/cgroup)"
echo "根下的子 cgroup: $(ls -d /sys/fs/cgroup/*/ | xargs -n1 basename | tr '\n' ' ')"
```

实测输出：

```
文件系统类型: cgroup2fs
内核提供的控制器: cpuset cpu io memory hugetlb pids rdma misc
根组已向下启用的控制器: cpu memory pids
当前 shell 属于: 0::/user.slice/user-0.slice/session-275.scope
根下的子 cgroup: dev-hugepages.mount ... init.scope ... system.slice user.slice
```

读法：

- `cgroup2fs` 表示 v2。
- **`cgroup.controllers` 是"内核有哪些"，`cgroup.subtree_control` 是"已向子目录启用了哪些"。** 子目录里只会出现已启用控制器的接口文件。本机根组没有启用 `cpuset`，所以后面用到它之前要先启用。
- `/proc/self/cgroup` 里 `0::` 开头是 v2 的格式，后面是当前进程所在的 cgroup 路径。这台机器的 shell 在 systemd 管理的 `user.slice` 下。
- 这些目录大多是 systemd 创建的：systemd 自己就是 cgroup 的使用者，每个服务、每个登录会话都有自己的组。

用 systemd 的视角看整棵树：

```bash
systemd-cgls --no-pager | head -12
```

[↑ 返回目录](#top)

## 3. 基本操作五步 <a id="s8"></a>

下面用一个普通的 `sleep` 进程走完整个流程：建组、启用控制器、设限、把进程放进去、清理。需要至少 4 个核。

```bash
CG=/sys/fs/cgroup/demo
ORIG=$(cat /sys/fs/cgroup/cgroup.subtree_control)       # 记下原样，最后恢复

# 1) 建 cgroup：建目录就行
mkdir $CG
# 2) 在父目录启用控制器，子目录才会出现 cpuset.* / memory.* 文件
echo "+cpuset +memory" > /sys/fs/cgroup/cgroup.subtree_control
# 3) 设限
echo 2-3  > $CG/cpuset.cpus          # 只能用 2、3 号核
echo 0    > $CG/cpuset.mems          # 内存只能来自 NUMA 节点 0
echo 200M > $CG/memory.max           # 内存上限 200 MiB

# 4) 普通地启动一个进程，再把它放进 cgroup
sleep 300 & PID=$!
echo "放入前: $(cut -d: -f3 /proc/$PID/cgroup)   Cpus_allowed_list=$(awk '/Cpus_allowed_list/{print $2}' /proc/$PID/status)"
echo $PID > $CG/cgroup.procs
echo "放入后: $(cut -d: -f3 /proc/$PID/cgroup)   Cpus_allowed_list=$(awk '/Cpus_allowed_list/{print $2}' /proc/$PID/status)"

# 5) 清理：cgroup 里没有进程了才能删目录；把控制器恢复成原样
kill $PID; wait $PID 2>/dev/null; sleep 0.5
rmdir $CG
case " $ORIG " in *" cpuset "*) ;; *) echo "-cpuset" > /sys/fs/cgroup/cgroup.subtree_control ;; esac
```

实测输出：

```
放入前: /user.slice/user-0.slice/session-274.scope   Cpus_allowed_list=0-7
放入后: /demo                                         Cpus_allowed_list=2-3
```

要点：

- **写入 PID 的那一刻限制就生效**，进程不用重启。进程之后创建的子进程和线程会继承这个 cgroup。
- 想让一个进程**从第一条指令起**就在 cgroup 里，用"子 shell 先进入，再 `exec`"：`( echo $BASHPID > $CG/cgroup.procs; exec 程序 )`，后面的例子都用这种写法。
- 退出 shell、进程结束都不会自动删除 cgroup 目录，要自己 `rmdir`；`systemd-run`（第 9 节）会替你清理。
- 一个新建的 cgroup 目录里会自动出现一批文件：`cgroup.procs`（组内进程）、`cgroup.controllers`（可用控制器）、`cgroup.subtree_control`（向下启用）、`cgroup.events`、`cgroup.kill`（写 1 杀掉全组）等，加上已启用控制器的接口文件（实测，如 `cpu.max`、`cpu.stat`）。

[↑ 返回目录](#top)

## 4. CPU <a id="s9"></a>

[↑ 返回目录](#top)

### 4.1 `cpuset`：限制能用哪些核 <a id="s10"></a>

```bash
CG=/sys/fs/cgroup/demo; ORIG=$(cat /sys/fs/cgroup/cgroup.subtree_control)
echo "+cpuset" > /sys/fs/cgroup/cgroup.subtree_control
mkdir $CG; echo 0 > $CG/cpuset.cpus; echo 0 > $CG/cpuset.mems

# 8 个忙等线程，看它们实际跑在哪些核上（预期：只有 0 号核）
( echo $BASHPID > $CG/cgroup.procs
  exec python3 -c "
import os, threading, time, subprocess
stop = False
def busy():
    while not stop: pass
[threading.Thread(target=busy, daemon=True).start() for _ in range(8)]
seen = set()
for _ in range(10):
    time.sleep(0.2)
    seen.update(int(x) for x in subprocess.run(['ps', '-L', '-o', 'psr=', '-p', str(os.getpid())], capture_output=True, text=True).stdout.split())
print('进程所在 cgroup:', open('/proc/self/cgroup').read().strip())
print('线程出现过的核:', sorted(seen))
" )

rmdir $CG
case " $ORIG " in *" cpuset "*) ;; *) echo "-cpuset" > /sys/fs/cgroup/cgroup.subtree_control ;; esac
```

实测输出：

```
进程所在 cgroup: 0::/demo
线程出现过的核: [0]
```

线程由内核调度，但它们继承进程的 cgroup，所以只能在 `cpuset.cpus` 允许的核上跑。8 个线程挤在 1 个核里，没有越界。

[↑ 返回目录](#top)

### 4.2 `cpu.max`：限制 CPU 时间的上限 <a id="s11"></a>

`cpu.max` 的格式是 `配额 周期`（微秒）。`50000 100000` 表示每 100 ms 周期内最多用 50 ms，即最多半个核。

```bash
CG=/sys/fs/cgroup/demo
echo "+cpu" > /sys/fs/cgroup/cgroup.subtree_control
mkdir $CG; echo "50000 100000" > $CG/cpu.max

# 单线程死循环，运行 4 秒墙钟时间
( echo $BASHPID > $CG/cgroup.procs; exec timeout 4 python3 -c "while 1: pass" )
awk '/usage_usec|nr_periods|nr_throttled|throttled_usec/' $CG/cpu.stat

rmdir $CG
```

实测输出：

```
usage_usec 2040062          ← 实际用了约 2.04 秒 CPU（墙钟 4 秒，约 51%）
nr_periods 40
nr_throttled 40             ← 40 个周期全部被限流
throttled_usec 1962203      ← 累计被压住约 1.96 秒
```

没有上限时这个死循环会占满一个核（4 秒用 4 秒 CPU）；限制后只用了一半。`cpu.stat` 记录了用量和被限流的情况。另有 `cpu.weight`（多个组争抢 CPU 时的相对份额，只在 CPU 紧张时起作用），本文没有实验（通用）。

`cpuset` 和 `cpu.max` 的区别：前者限制**在哪些核上**，后者限制**总共能用多少 CPU 时间**。两者可以同时用。

[↑ 返回目录](#top)

## 5. 内存 <a id="s12"></a>

```bash
CG=/sys/fs/cgroup/demo
echo "+memory" > /sys/fs/cgroup/cgroup.subtree_control
mkdir $CG
echo 100M > $CG/memory.max          # 内存上限
echo 0    > $CG/memory.swap.max     # 不允许用交换，否则超限时可能先换出而不是被杀

# 每次多占 20 MiB，共 200 MiB（预期：超过 100 MiB 前被杀）
( echo $BASHPID > $CG/cgroup.procs
  exec python3 -c "
import os
b = []
for i in range(1, 11):
    b.append(bytearray(os.urandom(20 * 1024 * 1024))); print('占用约', 20 * i, 'MiB', flush=True)
" )
echo "退出码=$?（137 = 被 SIGKILL）"
echo "memory.events: $(tr '\n' ' ' < $CG/memory.events)"
echo "memory.peak:   $(cat $CG/memory.peak)"

rmdir $CG
```

实测输出：

```
占用约 20 MiB
占用约 40 MiB
占用约 60 MiB
退出码=137（137 = 被 SIGKILL）
memory.events: low 0 high 0 max 35 oom 1 oom_kill 1 oom_group_kill 0
memory.peak:   104857600
```

读法：

- 占到 60 MiB 后下一次再要 20 MiB 就超过了 100 MiB（加上 python 自己占的内存），**先触发回收**（`max` 计数增加，这里是 35 次），回收不出来就 **OOM kill**（`oom_kill 1`）。被杀的是 cgroup 内的进程，机器上其他进程不受影响。
- 进程被杀时，bash 会额外打印一行 `Killed` 并回显整条命令，这是 shell 对被信号杀死的子进程的正常提示，不是错误。
- `memory.peak` 是历史峰值，正好顶到上限 104857600 字节。
- `memory.current` 是当前用量，`memory.stat` 是详细分类（页缓存、匿名内存等，本文没有展开）。
- 还有一个 `memory.high`：超过它只会被**限速回收**，不会被杀，适合当"软上限"（通用，本文没有实验）。
- 页缓存也算在 cgroup 的内存里；上限到了会先回收可回收的缓存，所以不是所有"用满"都会 OOM（通用）。

[↑ 返回目录](#top)

## 6. 进程数 `pids` <a id="s13"></a>

```bash
CG=/sys/fs/cgroup/demo
echo "+pids" > /sys/fs/cgroup/cgroup.subtree_control
mkdir $CG; echo 10 > $CG/pids.max

# 想起 30 个子进程（预期：组内总数到 10 个就失败）
( echo $BASHPID > $CG/cgroup.procs; exec python3 -c "
import subprocess
ok = fail = 0; ps = []
for i in range(30):
    try: ps.append(subprocess.Popen(['sleep', '3'])); ok += 1
    except OSError as e: fail += 1; err = e.strerror
print('成功', ok, '失败', fail, '失败原因:', err if fail else '-')
for p in ps: p.kill()
" )
echo "pids.events: $(tr '\n' ' ' < $CG/pids.events)"

sleep 0.5; rmdir $CG
```

实测输出：

```
成功 9 失败 21 失败原因: Resource temporarily unavailable
pids.events: max 42
```

上限 10 包括 python 进程自己，所以只能再起 9 个子进程。超限时 `fork` 返回 `EAGAIN`（"Resource temporarily unavailable"），进程不会被杀；`pids.events` 里的 `max` 记录被拒绝的次数（其中包含重试，所以比 21 大）。这是防 fork 炸弹的标准办法。

[↑ 返回目录](#top)

## 7. 层级与继承 <a id="s14"></a>

[↑ 返回目录](#top)

### 7.1 子组受父组限制 <a id="s15"></a>

```bash
R=/sys/fs/cgroup; echo "+memory" > $R/cgroup.subtree_control
mkdir $R/demo
echo 100M > $R/demo/memory.max; echo 0 > $R/demo/memory.swap.max
echo +memory > $R/demo/cgroup.subtree_control        # 父组向下启用 memory，子组才有 memory.max
mkdir $R/demo/child
echo 500M > $R/demo/child/memory.max                  # 子组自己设 500M（比父组的 100M 大）

( echo $BASHPID > $R/demo/child/cgroup.procs; exec python3 -c "
import os
b = []
for i in range(1, 8):
    b.append(bytearray(os.urandom(25 * 1024 * 1024))); print('子组内占用约', 25 * i, 'MiB', flush=True)
" )
echo "子组 memory.events: $(tr '\n' ' ' < $R/demo/child/memory.events)"
echo "父组 memory.events: $(tr '\n' ' ' < $R/demo/memory.events)"

rmdir $R/demo/child $R/demo
```

实测输出：

```
子组内占用约 25 MiB
子组内占用约 50 MiB
子组 memory.events: low 0 high 0 max 0 oom 0 oom_kill 1 oom_group_kill 0
父组 memory.events: low 0 high 0 max 35 oom 1 oom_kill 1 oom_group_kill 0
```

子组的上限是 500 MiB，但进程在 75 MiB 左右就被杀了：**父组的 100 MiB 才是真正的天花板**。子组的 `max` 计数是 0，触发限制的是父组（父组 `max 35`、`oom 1`）。所以：只调大子组的值突破不了父组，要从上往下检查每一层。

[↑ 返回目录](#top)

### 7.2 "内部进程"规则 <a id="s16"></a>

v2 规定：一个非根的 cgroup，如果自己里面**有进程**，就不能再向子组启用控制器。

```bash
CG=/sys/fs/cgroup/demo
echo "+memory" > /sys/fs/cgroup/cgroup.subtree_control
mkdir $CG; sleep 30 & P=$!; echo $P > $CG/cgroup.procs
{ echo +memory > $CG/cgroup.subtree_control; } 2>&1       # 预期：失败
kill $P; wait $P 2>/dev/null; sleep 0.3; rmdir $CG
```

实测输出：

```
bash: line 19: echo: write error: Device or resource busy
```

做法：想给子组设限，先把父组里的进程移到子组或别处，让父组里没有进程，再往 `cgroup.subtree_control` 写。这就是为什么 systemd 这类管理器把进程都放在叶子 cgroup 里，中间层只当容器。

[↑ 返回目录](#top)

## 8. 设备访问：设备文件、GPU、网卡 <a id="s17"></a>

[↑ 返回目录](#top)

### 8.1 设备文件的访问控制 <a id="s18"></a>

cgroup v2 的设备控制器没有接口文件，是基于 cgroup BPF 实现的：给 cgroup 挂一个 `BPF_PROG_TYPE_CGROUP_DEVICE` 类型的 eBPF 程序做白名单，覆盖 mknod、读、写，程序返回 0 则访问失败，错误码 `EPERM`（内核文档）。手工写这个程序比较麻烦，用 systemd 的 `DevicePolicy` 和 `DeviceAllow` 最方便：

```bash
systemd-run --scope -q -p DevicePolicy=strict -p DeviceAllow="/dev/null rw" -- bash -c '
for f in /dev/null /dev/zero /dev/urandom; do
  if (exec 3<$f) 2>/dev/null; then echo "  $f 可以打开"; else echo "  $f 打开被拒绝"; fi
done'
```

实测输出：

```
  /dev/null 可以打开
  /dev/zero 打开被拒绝
  /dev/urandom 打开被拒绝
```

- `DevicePolicy=strict`：只放行 `DeviceAllow` 列出的设备。实测 `/dev/zero`、`/dev/urandom` 也被拒绝。
- `DevicePolicy=closed`：在 `strict` 的基础上默认放行 `/dev/null`、`/dev/zero` 等几个标准伪设备（实测：用 `closed` 且只列 `/dev/null` 时，`/dev/zero` 仍然能打开；完整清单见 systemd 文档）。
- **验证设备限制要真正 `open`**：只 `ls` 看得到设备文件不说明能打开。判断前先 `[ -c 设备 ]`，因为 `exec 3<>文件` 在文件不存在时可能自己创建一个普通文件。

[↑ 返回目录](#top)

### 8.2 GPU：能控制"能不能用"，控制不了"用多少" <a id="s19"></a>

cgroup 对 GPU 的支持要分开看：

| 想控制的 | cgroup 能做吗 | 说明 |
|---|---|---|
| 能不能访问某张 GPU | **能**：`devices`（8.1） | 对象是设备文件，如 NVIDIA 的 `/dev/nvidia0`、AMD 的 `/dev/kfd` 和 `/dev/dri/renderD*`。这是开关：给了设备就能满负荷使用 |
| GPU 的算力份额（SM / CU 占比、时间片） | **主线内核的 cgroup 没有对应的控制器**（通用） | 多个 cgroup 共用同一张 GPU 时，cgroup 层面分不了算力。常见做法在 cgroup 之外：NVIDIA 的 MIG（硬件切分）、MPS（用户态服务，可按百分比限制线程占比）；AMD 的计算分区（需要驱动和硬件支持）。这些都不属于 cgroup（通用，本文未验证） |
| GPU 显存用量 | **较新的内核有 `dmem` 控制器**（内核文档），需要驱动接入 | 见下 |
| GPU 进程占用的主机内存、CPU 侧线程 | 能：`memory`、`cpu`、`cpuset` | 这部分是普通主机资源。GPU 显存一般不计入 `memory.max`（通用，未验证） |

**`dmem`**（内核文档，Device memory controller）：按"设备内存区域"做统计和限制，单位是字节。接口文件有 `dmem.max`、`dmem.min`、`dmem.low`（读写，用法和 `memory` 控制器一致）、`dmem.current`、`dmem.peak`，根组还有 `dmem.capacity`。文档的例子用的是 `xe` 驱动（Intel GPU）和 `vram0`、`stolen` 两个区域。要点：

- 它是否对某个厂商的 GPU 起作用，取决于**该 GPU 的内核驱动有没有接入**；内核文档里只给了 `xe` 的例子，NVIDIA 闭源驱动和 AMD 的情况本文没有查到，不能假定可用。
- **本机内核 6.8 没有这个控制器**（实测：`cat /sys/fs/cgroup/cgroup.controllers` 为 `cpuset cpu io memory hugetlb pids rdma misc`，没有 `dmem`）。

所以在现有的 Linux 发行版（如这台 Ubuntu 24.04）上，实际做法是：**cgroup 管访问和主机侧资源，显存和算力靠 MIG / MPS 这类分区机制，或靠框架自己限制**（如 PyTorch 的 `torch.cuda.set_per_process_memory_fraction`，通用）。Slurm 对 GPU 也只用了 `devices` 这一项（概念文档 3.6）。

[↑ 返回目录](#top)

### 8.3 网卡：RDMA 资源个数能限，带宽不能 <a id="s20"></a>

先分清两件事：**看不看得见、能不能用**（设备文件，以及容器用的网络命名空间）和**用多少**（带宽、连接数）。

| 想控制的 | cgroup 能做吗 | 说明 |
|---|---|---|
| 能不能打开 RDMA 设备文件（`/dev/infiniband/uverbsN`） | 理论上能：`devices`（8.1） | 它也是设备文件。但在 Slurm 里实际效果没有验证（概念文档 5.4） |
| RDMA 资源的**个数** | **能：`rdma` 控制器**（内核文档） | `rdma.max` 按设备限制 `hca_handle`（HCA 句柄数）和 `hca_object`（HCA 对象数）；`rdma.current`、`rdma.peak` 看用量，`rdma.events` 数被拒绝的分配。**限的是资源个数，不是带宽**。本机内核有这个控制器（`cgroup.controllers` 里有 `rdma`），但没有 RDMA 硬件，未实验 |
| 网络带宽（以太网或 RDMA） | **cgroup v2 没有网络带宽控制器**（内核文档中没有；v1 的 `net_cls`、`net_prio` 在 v2 没有对应物，通用） | 常见做法在 cgroup 之外：交换机和网卡侧的 QoS（团队约定的 `NCCL_IB_TC=104` 是 NCCL 给 RDMA 流量标记的 traffic class，让网络设备区分优先级，属于这一类）；以太网流量可以用 `tc` 加 eBPF 整形（通用，未验证） |
| 网络收发缓冲占用的内存 | 能：`memory` 控制器统计 socket 缓冲（`memory.stat` 里的 `sock`，内核文档） | 只是内存统计，不限速 |
| 容器里看不看得到某块网卡 | **不归 cgroup 管**，是网络命名空间（通用） | namespace 管"看见什么"，cgroup 管"用多少" |
| 按 IP 地址允许/禁止访问 | systemd 的 `IPAddressAllow` / `IPAddressDeny` | 基于 cgroup 上的 eBPF，由 systemd 配置（通用，本文未验证） |

另一个要注意的点（通用）：RDMA 的数据通路**绕过内核网络栈**（kernel bypass），所以内核里按网络栈做的整形（`tc` 等）对 RDMA 流量管不到，RDMA 的带宽公平性主要靠网络侧 QoS。

[↑ 返回目录](#top)

### 8.4 小结：cgroup 控制器与 GPU、网卡 <a id="s21"></a>

| 控制器 | 管什么 | 对 GPU / 网卡 |
|---|---|---|
| `devices`（eBPF） | 设备文件的访问 | **GPU、RDMA 网卡都适用**：能不能打开；管不了用量 |
| `rdma` | RDMA 资源个数 | 网卡：限 HCA 句柄和对象数；不限带宽 |
| `dmem`（较新内核） | 设备内存区域 | GPU 显存：需要驱动接入，本机内核没有 |
| `misc` | 一些无法抽象的标量资源（内核文档：如某些硬件的标量资源，需 `CONFIG_CGROUP_MISC`） | 内核文档没有把它和 GPU、网卡联系起来，本文不展开 |
| `cpu`、`cpuset`、`memory`、`pids` | 主机侧的 CPU、内存、进程数 | 管的是使用 GPU / 网卡的**进程**，不是设备本身 |
| `io` | 块设备（磁盘）带宽 | 不管 GPU，也不管网络 |

一句话：**cgroup 能"让进程只碰分给它的设备"，但不能"限制设备被用多少"**；GPU 的算力、显存和网络带宽的限制要靠设备自己的分区机制或网络侧 QoS。

[↑ 返回目录](#top)

## 9. 用 systemd 更方便 <a id="s22"></a>

手工操作适合学习原理；日常用 `systemd-run`，它替你建 cgroup、设限、启动程序、命令结束后清理。

```bash
# 一次性命令：限制在 1 号核、100 MiB（scope：前台运行，结束即清理）
systemd-run --scope -q -p AllowedCPUs=1 -p MemoryMax=100M -- \
  bash -c 'echo "cgroup=$(cut -d: -f3 /proc/self/cgroup)"; grep Cpus_allowed_list /proc/self/status; echo "memory.max=$(cat /sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup)/memory.max)"'

# 后台服务：启动后还能在线改限制
systemd-run -q --unit=cgdemo -p MemoryMax=200M sleep 60
echo "启动时 memory.max=$(cat /sys/fs/cgroup/system.slice/cgdemo.service/memory.max)"
systemctl set-property cgdemo.service MemoryMax=50M
echo "set-property 后 memory.max=$(cat /sys/fs/cgroup/system.slice/cgdemo.service/memory.max)"
systemctl stop cgdemo.service
```

实测输出：

```
cgroup=/system.slice/run-re1f506643d614f159ecbb651aca6afa6.scope
Cpus_allowed_list:	1
memory.max=104857600
启动时 memory.max=209715200
set-property 后 memory.max=52428800
```

- `systemd-run` 的参数和 cgroup 文件的对应：`AllowedCPUs` → `cpuset.cpus`，`MemoryMax` → `memory.max`，`TasksMax` → `pids.max`，`CPUQuota` → `cpu.max`，`DeviceAllow`/`DevicePolicy` → 设备 eBPF（对应关系通用；本文实测了前两项和设备两项）。
- `systemctl set-property` 修改**运行中**的服务，实际上就是改它的 cgroup 文件，立刻生效。
- 想让限制在重启后保留，要写进 systemd 单元文件（`[Service]` 段里的 `MemoryMax=` 等）；单纯往 `/sys/fs/cgroup` 写的值重启后消失（通用）。
- `systemd-cgls` 看树，`systemd-cgtop` 看各组的实时 CPU、内存用量（`systemd-cgtop` 本文没有运行）。
- 实测中 systemd 会按需自己在根组启用 `cpuset` 控制器；如果你自己也操作根组的 `cgroup.subtree_control`，可能看到它被 systemd 改过。

[↑ 返回目录](#top)

## 10. 常见问题 <a id="s23"></a>

| 现象 | 原因与处理 |
|---|---|
| `mkdir` 后目录里没有 `memory.max` 之类的文件 | 父目录没有启用该控制器：`echo +memory > <父目录>/cgroup.subtree_control` |
| `rmdir` 报 `Device or resource busy`（实测） | cgroup 里还有进程（`cat <目录>/cgroup.procs` 看）；先结束或移走进程，再删 |
| 写 `cgroup.subtree_control` 报 `Device or resource busy`（实测） | 这个 cgroup 自己里面有进程，违反"内部进程"规则（7.2） |
| 进程退出码 137 | 被 `SIGKILL`，内存超限时常见；看 `memory.events` 的 `oom_kill` 确认（5） |
| 调大了子组的限制还是被杀 | 父组（或更上层）的限制更小（7.1） |
| 读 `memory.max` 得到 `max` | 这一层没设限，限制在上层；`max` 就是"不限制" |
| 进程在 cgroup 里，但某些子进程不受限 | 子进程如果由别的守护进程代为启动（如容器运行时），它们属于守护进程的 cgroup，不是你的（通用） |
| 普通用户写不了 `/sys/fs/cgroup` | 需要 root，或让 systemd 把一棵子树委派给该用户（`Delegate=yes`，通用） |
| 重启后设置丢失 | 手工写入的值不持久；需要持久就用 systemd 单元（9） |
| 看不到进程在哪个 cgroup | `cat /proc/<PID>/cgroup`（v2 格式 `0::<路径>`） |

[↑ 返回目录](#top)

## 11. 清理与自检 <a id="s24"></a>

本文所有例子都会自己删除建的目录。跑完后可以检查：

```bash
ls -d /sys/fs/cgroup/demo* 2>&1                         # 预期：No such file
cat /sys/fs/cgroup/cgroup.subtree_control               # 预期：与第 2 节开始时一致（systemd 可能自己加了 cpuset）
systemctl list-units 'cgdemo*' --no-legend              # 预期：空
```

[↑ 返回目录](#top)

## 12. 进一步 <a id="s25"></a>

**与其他系统的关系（简述）**：

- **容器（Docker 等）**：每个容器有自己的 cgroup（如 `docker-<id>.scope`），限制就是通过本文的这些文件设置的。
- **Slurm 等调度系统**：它们在启动作业时按调度结果往 cgroup 里写限制，用到的也是同一套接口。详见 [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) 第 2 章。

**参考**：

- [Linux 内核文档：Control Group v2](https://docs.kernel.org/admin-guide/cgroup-v2.html)（最权威，接口文件的完整说明）
- `man 7 cgroups`、`man 5 systemd.resource-control`（`systemd-run` 的 `-p` 参数含义）

**自测练习**（答案都可以用本文的命令验证）：

1. 建一个 cgroup，限制只能用 1 号核且最多占 25% 的 CPU，跑一个 4 线程的死循环，用 `cpu.stat` 和 `ps -L -o psr` 验证。
2. 给 cgroup 设 `memory.high=50M`、`memory.max=100M`，让进程占 80 MiB，观察 `memory.events` 里 `high` 和 `max` 的变化，进程会不会被杀？
3. 把 `pids.max` 设为 5，在组内运行一个 `bash -c 'for i in $(seq 10); do sleep 1 & done; wait'`，看有几个 `sleep` 起来了。

[↑ 返回目录](#top)
