# 实验日志精选（本地保留的 13 份核心证据）

来源：head 上 `/mnt/ds/hpc/logs/`（**全量日志仍在集群上**，本地只保留文档引用的核心证据；
其余为复跑/中间过程，数字已记录在文档正文）。
对应文档：[advanced-roce.md](../../advanced-roce.md) 第 6/7 章、[advanced-roce-2.md](../../advanced-roce-2.md) 第 4 章。

| 日志 | 作业 | 保留理由 |
|---|---|---|
| amd-ar-fab-27 | 27 | **fabric 组正式结果**（GPU 4-7，busbw 163.23 GB/s，6.4/6.6） |
| amd-ar-eth1-28 | 28 | **eth1 对照组正式结果**（GPU 0-3，3.36 GB/s，6.4/6.6） |
| b300-ar-eth1-35 | 35 | **B300 组正式结果**（`=eth1` 精确匹配，1.47 GB/s，6.6） |
| amd-ar-fab-23 | 23 | 坑①现场：缺 synchronize 的假带宽 67740 GB/s（6.7-1） |
| nvidia-ar-eth1-32 | 32 | 坑④现场：`NCCL_SOCKET_IFNAME=eth1` 前缀匹配带上 eth10-17 → bind failed（6.7-4） |
| amd-ar-fab-37 | 37 | 坑⑥现场：MASTER_PORT 撞车 EADDRINUSE（6.7-6） |
| amd-ar-fab-30 / amd-ar-eth1-31 | 30/31 | mem-bind 对照（163.05 / 3.33，"内存 NUMA 不敏感"的依据，6.6） |
| amd-ar-eth1-38 / amd-ar-fab-39 | 38/39 | 并发首跑（3.41 / 118.17，6.9） |

| amd-ar-docker-52 | 52 | 第 7 章容器实验：官方镜像 torch 2.7.1 + privileged（9.00 GB/s，含 `gfx942` 告警） |
| amd-ar-dock4-58 | 58 | 第 7 章：容器内强制 16 通道（42.99 GB/s，主因一定现场） |
| amd-ar-dock6-64 | 64 | 第 7 章主因①现场：16 通道修复后 44.34（该跑 cpuset-mems 实为空值，见 7.3-8 更正） |

| amd-ar-dock8-70 | 70 | 第 7 章主因②现场：物理 ROCR 修复后 88.06 GB/s（cudaDev 0 = nvmlDev 4 凭据） |
| amd-ar-dock9-72 | 72 | **第 7 章容器组最终结果**（162.43 GB/s，追平宿主机基线） |

| amd-ar-pyxis1-79 | 79 | **roce-2 章 4.2 核限制现场**：pyxis 容器 32 核 116.11 GB/s（16 通道正常、零透传，排除通道塌缩后的单变量证据） |
| amd-ar-pyxis2-80 | 80 | roce-2 章 4.3 坑现场：无占位作业落 socket0（探针行可证，已取消重测） |
| amd-ar-pyxis2-83 | 83 | **roce-2 章最终结果**：80 核（20/GPU）163.28 GB/s 追平宿主机基线，验收通过（4.1） |

**未保留**（集群 `/mnt/ds/hpc/logs/` 仍在）：25（无 TC 对照 116.87）、34（`^` 排除法尝试）、36/45/46（并发重复跑）、40–44（B300 复跑 ×5：1.36–1.69）——数字均见 6.6/6.8。
