来源模型：Fable 5
测试题目：T07｜Coding：DAG 任务调度器

# DAG 任务调度器

基于 Python 3.12 标准库实现的确定性有向无环图（DAG）任务调度器：读取 `tasks.json`，在固定数量 worker 上模拟非抢占式调度，输出调度结果、makespan、关键路径、worker 利用率与最大并发数。

## 运行方式

```bash
python scheduler.py tasks.json --out schedule.json
```

运行测试：

```bash
python -m unittest -v
```

无第三方依赖，可在 Windows / macOS / Linux 运行。

## 输入格式

```json
{
  "max_workers": 2,
  "tasks": [
    {"id": "design", "duration": 3, "depends_on": []},
    {"id": "frontend", "duration": 5, "depends_on": ["design"]},
    {"id": "backend", "duration": 4, "depends_on": ["design"]},
    {"id": "release", "duration": 2, "depends_on": ["frontend", "backend"]}
  ]
}
```

- `max_workers`：大于 0 的整数（布尔值会被显式拒绝）；
- `id`：非空字符串且全局唯一；
- `duration`：大于 0 的整数；
- `depends_on`：任务 ID 字符串数组（重复项去重）。

## 算法说明

### 1. 校验（`parse_input` / `find_cycle`）

按顺序检查：JSON 顶层结构、字段存在性、类型、`max_workers > 0`、ID 唯一且非空、`duration > 0`、依赖数组类型，然后检查未知依赖、自依赖，最后用迭代式三色 DFS 检测依赖环。发现环时通过 parent 链还原出一条真实环路，错误信息形如：

```
ERROR: dependency cycle detected: a -> b -> c -> a (each task depends on the next one)
```

其中 `x -> y` 表示 “x 依赖 y”。任何校验失败均向 stderr 输出错误并以退出码 1 结束，且不会写出任何（含部分的）`schedule.json`——输出文件只在全部计算完成并序列化成字符串之后才被创建。

### 2. critical_remaining（`compute_critical_remaining`）

定义：`crit(t) = duration(t) + max(crit(s) for s in successors(t), default 0)`，即任务自身时长加上从它出发（沿“被依赖”方向）到任意终点的最大后继时长之和。用 Kahn 拓扑排序（`heapq` 保证确定性）得到顺序，再逆序做一次动态规划即可。

### 3. 调度模拟（`simulate`）

事件驱动模拟，时间从 0 开始：

1. 在当前时刻，把就绪任务按 `(-critical_remaining, id)` 排序，依次分配给空闲 worker；worker 选择“编号最小的空闲 worker”（0 起始编号），保证确定性；
2. 无可分配时，把时间推进到最早的任务完成时刻；
3. **同一时刻完成的所有任务先统一完成**（释放 worker、更新依赖计数、加入就绪集合），之后才进行下一轮任务选择（规则 7）；
4. 全程记录每个 worker 的忙碌时间与运行中的最大并发数。

该策略是基于 critical_remaining 的确定性列表调度（list scheduling），不保证全局最优 makespan（题目亦不要求）。

### 4. critical_path（`compute_critical_path`）

在不考虑 worker 限制的依赖图上求按 duration 总和最长的路径。逆拓扑序动态规划，每个节点记录 `(最大总时长, 对应路径)`；总时长并列时取任务 ID 序列字典序最小的路径，可归纳证明每个节点保存的都是其所有最长路径中字典序最小者，全局再取 `(-total, path)` 最小的结果。

## 输出格式（schedule.json）

- `tasks`：按 `start`、再按 `id` 排序，每项含 `id` / `start` / `finish` / `worker`（worker 为 0 起始整数编号）；
- `makespan`：全部任务完成时刻；
- `critical_path`：任务 ID 序列；
- `utilization`：数组，每项含 `worker`、`busy`（忙碌时间）与 `utilization`（busy / makespan，保留 6 位小数；无任务时为 0.0）；
- `max_parallelism`：实际运行中的最大并发任务数。

## 复杂度

设 V 为任务数、E 为依赖边数、W 为 worker 数：

- 校验与环检测：O(V + E)；
- 拓扑排序与 critical_remaining：O((V + E) · log V)；
- critical_path：O(V + E) 次比较，但节点存储完整路径，最坏时间/空间为 O(V²)（路径比较与复制）；
- 调度模拟：每轮对就绪队列排序，最坏 O(V² · log V)；堆操作 O(V · log V + V · log W)。

对常规规模（数千任务）足够快；超大规模图可将 critical_path 的路径存储改为后继指针回溯以降到线性空间。

## 目录结构

```
scheduler.py                          主程序
README.md                             本文件
tests/test_scheduler.py               unittest 测试（34 个用例）
fixtures/normal.json                  正常样例（题目示例）
fixtures/tie_priority.json            critical_remaining 并列（按 id 决胜）
fixtures/multi_worker.json            3 worker 样例
fixtures/unknown_dep.json             未知依赖（错误）
fixtures/cycle.json                   依赖环（错误）
fixtures/self_dep.json                自依赖（错误）
```
