# Manifest

- **来源模型**：Fable 5
- **模型文件标识**：Fable 5
- **测试题目**：T07｜Coding：DAG 任务调度器
- **完成日期**：2026-07-21
- **任务执行时长**：约 8 分钟（02:21 开始，02:29 完成，UTC+8）
- **Token 用量**：客户端未暴露精确计量；估算本任务消耗约 25K～35K tokens（含系统上下文、代码生成与测试运行往返）

## 文件清单

| 文件 | 说明 |
| --- | --- |
| `scheduler.py` | 主程序（校验、环检测、critical_remaining、调度模拟、critical_path、CLI） |
| `README.md` | 算法、调度规则与复杂度说明 |
| `tests/__init__.py` | 测试包标记 |
| `tests/test_scheduler.py` | unittest 测试，34 个用例 |
| `fixtures/normal.json` | 正常样例（题目示例，2 workers） |
| `fixtures/tie_priority.json` | critical_remaining 并列样例（按 id 字典序决胜） |
| `fixtures/multi_worker.json` | 3 worker 样例 |
| `fixtures/unknown_dep.json` | 未知依赖错误样例 |
| `fixtures/cycle.json` | 依赖环错误样例（a→b→c→a） |
| `fixtures/self_dep.json` | 自依赖错误样例 |
| `schedule_normal.json` | fixture 真实运行输出 |
| `schedule_multi_worker.json` | fixture 真实运行输出 |
| `schedule_tie_priority.json` | fixture 真实运行输出 |
| `Fable 5__T07__test-and-fixtures.log` | 测试与 fixture 运行完整日志 |
| `Fable 5__T07__manifest.md` | 本文件 |

## 算法摘要

1. **校验**：逐层检查 JSON 结构 / 字段 / 类型 / 值域（拒绝布尔型整数），再检查重复 ID、未知依赖、自依赖；迭代式三色 DFS 检测依赖环并通过 parent 链还原一条真实环路输出。
2. **critical_remaining**：Kahn 拓扑排序（堆保证确定性）后逆序 DP：`crit(t) = duration(t) + max(crit(successors))`。
3. **调度模拟**：事件驱动列表调度。就绪任务按 `(-critical_remaining, id)` 排序，分配给编号最小的空闲 worker（0 起始）；同一时刻完成的任务统一完成后再选择新任务；全程记录 busy 时间与最大并发数。
4. **critical_path**：逆拓扑序 DP 求 duration 加权最长路径，并列时保留任务 ID 序列字典序最小的路径。
5. **输出安全**：结果先完整序列化为字符串再写文件，任何错误路径下不会产生部分 `schedule.json`；错误信息写 stderr，退出码 1。

## 命令

```bash
# 全部测试
python -m unittest -v

# 正常 fixtures
python scheduler.py fixtures/normal.json --out schedule_normal.json
python scheduler.py fixtures/multi_worker.json --out schedule_multi_worker.json
python scheduler.py fixtures/tie_priority.json --out schedule_tie_priority.json

# 错误 fixtures（非 0 退出码，不生成输出文件）
python scheduler.py fixtures/unknown_dep.json --out x.json
python scheduler.py fixtures/cycle.json --out x.json
python scheduler.py fixtures/self_dep.json --out x.json
```

（实际执行环境为 Windows `py -3.12`，Python 3.12.10。）

## 测试结果

- `python -m unittest -v`：**34 个测试全部通过（OK）**，覆盖：
  - critical_remaining 数值与优先级排序；
  - 最长路径并列（含分叉后缀并列，取字典序最小序列）；
  - 同一时刻多任务完成后再统一选择新任务（规则 7）;
  - worker 分配（最小空闲编号）、并发上限与依赖约束不变量；
  - 确定性（输入顺序无关、重复运行一致）；
  - 全部错误类型：JSON 损坏、字段缺失、类型错误（含布尔）、空/非法 ID、重复 ID、非法 duration、未知依赖、自依赖、依赖环（校验环路序列真实成环）、出错时不生成输出文件。
- fixtures 运行：`normal`（makespan 10）、`multi_worker`（makespan 13）、`tie_priority`（makespan 5）输出正确；3 个错误 fixture 均退出码 1 且未生成文件。完整输出见 `Fable 5__T07__test-and-fixtures.log`。

## 已知限制

1. 调度采用 critical_remaining 贪心列表调度，只保证规则确定性，不保证全局最优 makespan（符合题目要求）。
2. `compute_critical_path` 为每个节点保存完整路径以实现字典序并列决胜，最坏时间/空间 O(V²)；超大规模图可改为后继指针回溯优化。
3. duration 与时间均为整数刻度；`utilization` 为浮点数并四舍五入到 6 位小数。
4. worker 编号为 0 起始整数；空任务列表时 makespan 为 0、各 worker utilization 记为 0.0。
