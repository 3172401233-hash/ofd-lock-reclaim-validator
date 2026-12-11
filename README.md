# OFD Lock Reclaim Validator

零第三方依赖的 Python 参考实现与验收器，用于复现并修复文件服务滚动重启时的 Open File Description（OFD）区域锁回收问题。项目把题面中的竞态固化为可执行状态机、确定性攻击剧本、独立不变量检查、有界内存测试、并发测试和 SLO 基准。

初始快照只有本说明和任务元数据，没有既有服务代码，因此这里交付的是可直接运行的正确协议模型与验收 oracle；`tests/test_os_ofd_kernel.py` 还在 Linux 上验证真实 `F_OFD_SETLK` 的 `dup` 共享与冲突语义。

## 解决的核心问题

旧实现把锁绑在路径或可复用 inode 上，并把“关闭一个描述符副本”当成“释放整个打开实例的锁”。这会在以下链路中产生错误所有权：

- 同一打开实例的描述符经 `dup`、fork 继承或 FD 传递分布在父进程和多个 worker；
- 旧 worker 关闭一份副本时，新 worker/父进程仍持有同一打开实例和区域锁；
- 升级等待中的 worker 退出，取消或唤醒事件被后续请求误读为授权；
- `unlink` 后同路径立即 `create`，inode 编号复用使旧代次令牌命中新文件；
- 按路径合并等待队列，使旧文件代次和新文件代次互相阻塞，形成死锁。

本项目的不变量是：锁只绑定不可变 `FileIdentity` 和字节范围；每个重叠区域在同一时刻最多有一个排他所有者；旧代次令牌不能解锁、降级或覆盖新代次；描述符引用计数归零时才回收打开实例的锁，且每个锁只移除一次；每个等待者只有一个终态和一次唤醒；升级失败保留原锁，不留下半升级状态。

## 快速运行

要求 Python 3.11+，不需要安装依赖：

```bash
python3 -m unittest discover -s tests -v
python3 -m ofd_lock_reclaim.cli chaos
python3 -m ofd_lock_reclaim.cli benchmark --pairs 12000 --threads 4
```

生成机器可读报告：

```bash
python3 -m ofd_lock_reclaim.cli chaos --json > artifacts/chaos-report.json
python3 -m ofd_lock_reclaim.cli benchmark --pairs 12000 --threads 4 --json > artifacts/slo-report.json
```

当前容器内完整测试为 `25 tests OK`。保存的混沌报告 `artifacts/chaos-report.json` 中 6 个阶段全部通过，恢复控制器测得的单次 worker 清理约 `0.122 ms`；SLO 报告 `artifacts/slo-report.json` 中受滚动重启扰动的吞吐/基线比为 `1.067`，P99/基线比为 `0.535`，滚动循环最大恢复样本约 `18.1 ms`，均远低于 3 秒、75% 吞吐和 P99 +20% 限制。性能数字随共享机器负载变化，CLI 会按阈值显式判定。

## 代码结构

- `ofd_lock_reclaim/identity.py`：路径绑定、`unlink`/`rename`、路径代次和复用 inode 标识。
- `ofd_lock_reclaim/ranges.py`：半开字节区间、重叠与交集判断。
- `ofd_lock_reclaim/coordinator.py`：描述符引用、打开实例、区域锁、等待队列、升级、超时、取消和单次完成。
- `ofd_lock_reclaim/validator.py`：扫描当前状态，检查所有权、代次、引用计数、队列和容量一致性。
- `ofd_lock_reclaim/chaos.py`：题面攻击的确定性六阶段剧本。
- `ofd_lock_reclaim/recovery.py`：worker 退出恢复、3 秒截止时间和稳定状态检查。
- `ofd_lock_reclaim/slo.py`：无故障基线与持续滚动重启扰动的吞吐/P99 对照。
- `ofd_lock_reclaim/records.py`：有界完成记录和事件环。
- `ofd_lock_reclaim/limits.py`：文件、锁、范围、等待者、描述符、实例、记录和墓碑上限。
- `tests/`：身份代次、引用计数、等待/升级、混沌验收、内存上限、多线程和真实 Linux OFD 测试。

## 使用示例

```python
from ofd_lock_reclaim import LockCoordinator, LockMode, run_full_chaos

coord = LockCoordinator()
coord.create_file("data/ofd.dat")
parent = coord.open_file("data/ofd.dat", worker_id="parent")
old_worker = coord.duplicate_descriptor(parent.handle_id, worker_id="worker-old")
new_worker = coord.duplicate_descriptor(parent.handle_id, worker_id="worker-new")

token = coord.acquire(
    request_id="owner-lock",
    handle_id=new_worker.handle_id,
    region=(0, 4096),
    mode=LockMode.EXCLUSIVE,
)

# 只关闭旧 worker 的一份副本：引用数从 3 降到 2，锁仍然有效。
coord.worker_exit("worker-old")
coord.close_descriptor(new_worker.handle_id)
coord.close_descriptor(parent.handle_id)  # 最后一个有效引用，回收一次锁

report = run_full_chaos()
report.raise_if_failed()
```

## 需求到实现的对应

| 题面要求 | 实现与测试证据 |
| --- | --- |
| 任一区域只有一个有效锁所有者 | `coordinator._compatible_locked` 统一检查区间和共享/排他兼容性；`validator.py` 成对扫描活动锁；`test_wait_upgrade.py`、`test_concurrency_slo.py` |
| 旧代次不能解锁、降级或覆盖新代次 | `LockToken` 带 `file_id/path_generation/inode_token/lock_id/epoch`；`unlock` 和升级校验逐字段比对；`test_identity_generation.py`、`test_wait_upgrade.py` |
| `rename`、`unlink`、路径复用绑定原文件身份 | `PathNamespace` 中路径只是映射，`FileIdentity` 不可变；`test_identity_generation.py` 和混沌 `path-generation-and-rename-binding` |
| 描述符复制与最后引用关闭不能产生两个释放 | `DescriptorHandle` 共享 `OpenInstance.refcount`；`_close_handle_locked` 只在归零回收，`_remove_lock_locked` 去重；`test_descriptor_refs.py` |
| 阻塞请求只能得到一次唤醒 | `Waiter` 终态转换只执行一次，`wake_count` 单调；条件变量唤醒后重新检查状态；`test_wait_upgrade.py` |
| 升级失败不留半锁或死锁 | 升级期间保留原锁，授权时在同一协调锁内原子改 mode/range/epoch；取消/超时只删除等待项；`test_wait_upgrade.py` |
| 跨代次等待队列不能合并 | 每个 `FileIdentity` 一个 `FileLockState` 和队列；同路径重建得到新 `file_id`；`test_chaos_acceptance.py` 的 `separate-generation-queues` |
| 故障恢复不超过 3 秒 | `RecoveryController` 计时并检查截止时间；混沌和 SLO 报告输出恢复耗时；`test_chaos_acceptance.py` |
| 吞吐不低于基线 75%、P99 增幅不超过 20% | `slo.run_slo_benchmark` 用同一协调器比较正常负载与滚动重启扰动，CLI 按阈值返回退出码 |
| 锁、范围、等待者、描述符引用、完成记录有真实上限 | `Limits` 与 `deque(maxlen=...)`、容量异常测试；`test_memory_bounds.py` |
| 未受影响文件保持访问 | 混沌首尾运行 `unaffected-files-available`，使用独立路径和区间；完整报告通过 |
| 真实 OFD 描述符语义 | `tests/test_os_ofd_kernel.py` 使用 `F_OFD_SETLK` 验证 `dup` 共享、关闭副本后独立打开者仍冲突、解锁后可获取 |

## 集成到真实文件服务时的映射

该包是协议参考和验收器。接入真实服务时，可把 `FileIdentity` 映射为服务维护的稳定文件 UUID 加内核身份；若只能使用 `stat`，应同时记录 `st_dev`、`st_ino` 和可靠的出生/代次证据，不能只信任可能复用的 inode 号。描述符表应维护到 Open File Description 的引用计数，worker 退出只关闭自己的 FD 表项；跨进程传递 FD 后，接收方必须登记同一打开实例引用。锁状态变更、等待队列和唤醒应在同一线性化锁内完成，唤醒仅作为状态变化通知，等待线程醒来后必须重新校验授权状态。

## 验证入口

- 全部测试：`python3 -m unittest discover -s tests`
- 确定性攻击剧本：`python3 -m ofd_lock_reclaim.cli chaos`
- SLO 基准：`python3 -m ofd_lock_reclaim.cli benchmark`
- 编程式验收：`from ofd_lock_reclaim import run_full_chaos, check_coordinator, LockCoordinator`
