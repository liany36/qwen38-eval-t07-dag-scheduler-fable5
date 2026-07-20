#!/usr/bin/env python3
# Source model: Fable 5
"""DAG task scheduler.

Reads a task graph from a JSON file, validates it, simulates a deterministic
non-preemptive schedule on a fixed pool of workers, and writes the resulting
schedule (tasks, makespan, critical path, per-worker utilization and maximum
parallelism) to an output JSON file.

Usage:
    python scheduler.py tasks.json --out schedule.json

Only the Python standard library is used.
"""

from __future__ import annotations

import argparse
import heapq
import json
import sys


class SchedulerError(Exception):
    """Raised for any invalid input (format, values, graph structure)."""


def _is_strict_int(value) -> bool:
    # bool is a subclass of int and must be rejected explicitly.
    return isinstance(value, int) and not isinstance(value, bool)


def parse_input(data):
    """Validate raw JSON data and return (max_workers, tasks).

    ``tasks`` is a dict mapping task id to
    ``{"id": str, "duration": int, "depends_on": [str, ...]}`` with duplicate
    dependency entries removed (order preserved).

    Raises SchedulerError on any violation, including unknown dependencies,
    self dependencies and dependency cycles.
    """
    if not isinstance(data, dict):
        raise SchedulerError("top-level JSON value must be an object")

    if "max_workers" not in data:
        raise SchedulerError("missing required field 'max_workers'")
    max_workers = data["max_workers"]
    if not _is_strict_int(max_workers):
        raise SchedulerError("'max_workers' must be an integer")
    if max_workers <= 0:
        raise SchedulerError("'max_workers' must be greater than 0")

    if "tasks" not in data:
        raise SchedulerError("missing required field 'tasks'")
    raw_tasks = data["tasks"]
    if not isinstance(raw_tasks, list):
        raise SchedulerError("'tasks' must be an array")

    tasks = {}
    for index, item in enumerate(raw_tasks):
        if not isinstance(item, dict):
            raise SchedulerError(f"task at index {index} must be an object")
        for field in ("id", "duration", "depends_on"):
            if field not in item:
                raise SchedulerError(
                    f"task at index {index} is missing field '{field}'"
                )
        task_id = item["id"]
        if not isinstance(task_id, str) or task_id == "":
            raise SchedulerError(
                f"task at index {index}: 'id' must be a non-empty string"
            )
        if task_id in tasks:
            raise SchedulerError(f"duplicate task id: '{task_id}'")
        duration = item["duration"]
        if not _is_strict_int(duration):
            raise SchedulerError(f"task '{task_id}': 'duration' must be an integer")
        if duration <= 0:
            raise SchedulerError(
                f"task '{task_id}': 'duration' must be greater than 0"
            )
        deps = item["depends_on"]
        if not isinstance(deps, list) or any(
            not isinstance(dep, str) for dep in deps
        ):
            raise SchedulerError(
                f"task '{task_id}': 'depends_on' must be an array of strings"
            )
        tasks[task_id] = {
            "id": task_id,
            "duration": duration,
            "depends_on": list(dict.fromkeys(deps)),
        }

    for task_id, task in tasks.items():
        for dep in task["depends_on"]:
            if dep == task_id:
                raise SchedulerError(f"task '{task_id}' depends on itself")
            if dep not in tasks:
                raise SchedulerError(
                    f"task '{task_id}' depends on unknown task '{dep}'"
                )

    cycle = find_cycle(tasks)
    if cycle:
        raise SchedulerError(
            "dependency cycle detected: "
            + " -> ".join(cycle)
            + " (each task depends on the next one)"
        )

    return max_workers, tasks


def find_cycle(tasks):
    """Return one dependency cycle as [t1, t2, ..., t1] where each task
    depends on the next one, or None if the graph is acyclic.

    Deterministic: nodes and edges are visited in sorted order.
    """
    WHITE, GRAY, BLACK = 0, 1, 2
    color = {task_id: WHITE for task_id in tasks}
    parent = {}

    for root in sorted(tasks):
        if color[root] != WHITE:
            continue
        color[root] = GRAY
        stack = [(root, iter(sorted(tasks[root]["depends_on"])))]
        while stack:
            node, dep_iter = stack[-1]
            advanced = False
            for dep in dep_iter:
                if color[dep] == WHITE:
                    parent[dep] = node
                    color[dep] = GRAY
                    stack.append((dep, iter(sorted(tasks[dep]["depends_on"]))))
                    advanced = True
                    break
                if color[dep] == GRAY:
                    # dep is an ancestor of node on the DFS stack; the edge
                    # node -> dep closes a cycle. Walk parent links back to dep.
                    chain = [node]
                    current = node
                    while current != dep:
                        current = parent[current]
                        chain.append(current)
                    # chain = [node, ..., dep] where each element is depended
                    # on by the previous walker; reversed it follows the
                    # "depends on" direction.
                    cycle = list(reversed(chain))
                    cycle.append(cycle[0])
                    return cycle
            if not advanced:
                color[node] = BLACK
                stack.pop()
    return None


def _build_successors(tasks):
    successors = {task_id: [] for task_id in tasks}
    for task_id, task in tasks.items():
        for dep in task["depends_on"]:
            successors[dep].append(task_id)
    for succ_list in successors.values():
        succ_list.sort()
    return successors


def _topological_order(tasks):
    """Deterministic Kahn topological order (dependencies before dependents)."""
    indegree = {task_id: len(task["depends_on"]) for task_id, task in tasks.items()}
    successors = _build_successors(tasks)
    ready = [task_id for task_id in tasks if indegree[task_id] == 0]
    heapq.heapify(ready)
    order = []
    while ready:
        node = heapq.heappop(ready)
        order.append(node)
        for succ in successors[node]:
            indegree[succ] -= 1
            if indegree[succ] == 0:
                heapq.heappush(ready, succ)
    if len(order) != len(tasks):
        raise SchedulerError("dependency cycle detected")
    return order


def compute_critical_remaining(tasks):
    """critical_remaining[t] = duration(t) + max total duration of any
    successor chain starting right after t (0 if t has no successors)."""
    successors = _build_successors(tasks)
    order = _topological_order(tasks)
    critical = {}
    for task_id in reversed(order):
        tail = max((critical[s] for s in successors[task_id]), default=0)
        critical[task_id] = tasks[task_id]["duration"] + tail
    return critical


def compute_critical_path(tasks):
    """Longest dependency path (by total duration), ignoring workers.

    Among paths of equal total duration, returns the lexicographically
    smallest sequence of task ids.
    """
    if not tasks:
        return []
    successors = _build_successors(tasks)
    order = _topological_order(tasks)
    total = {}
    path = {}
    for task_id in reversed(order):
        best_total = 0
        best_path = []
        for succ in successors[task_id]:
            cand_total, cand_path = total[succ], path[succ]
            if cand_total > best_total or (
                cand_total == best_total and cand_path < best_path
            ):
                best_total, best_path = cand_total, cand_path
        total[task_id] = tasks[task_id]["duration"] + best_total
        path[task_id] = [task_id] + best_path

    best_key = None
    best_start = None
    for task_id in tasks:
        key = (-total[task_id], path[task_id])
        if best_key is None or key < best_key:
            best_key = key
            best_start = task_id
    return path[best_start]


def simulate(tasks, max_workers):
    """Run the deterministic scheduling simulation.

    Returns (schedule, makespan, busy, max_parallelism) where ``schedule``
    maps task id to {"id", "start", "finish", "worker"} and ``busy`` maps
    worker index (0-based) to total busy time.
    """
    critical = compute_critical_remaining(tasks)
    successors = _build_successors(tasks)
    pending = {task_id: len(task["depends_on"]) for task_id, task in tasks.items()}

    ready = [task_id for task_id in tasks if pending[task_id] == 0]
    free_workers = list(range(max_workers))
    heapq.heapify(free_workers)
    running = []  # heap of (finish, task_id, worker)
    schedule = {}
    busy = [0] * max_workers
    current_time = 0
    makespan = 0
    max_parallelism = 0
    completed = 0
    total = len(tasks)

    while completed < total:
        if ready and free_workers:
            # Priority: larger critical_remaining first, then id lexicographic.
            ready.sort(key=lambda t: (-critical[t], t))
            queue = ready
            ready = []
            for position, task_id in enumerate(queue):
                if not free_workers:
                    ready = queue[position:]
                    break
                worker = heapq.heappop(free_workers)
                duration = tasks[task_id]["duration"]
                finish = current_time + duration
                schedule[task_id] = {
                    "id": task_id,
                    "start": current_time,
                    "finish": finish,
                    "worker": worker,
                }
                busy[worker] += duration
                heapq.heappush(running, (finish, task_id, worker))
            max_parallelism = max(max_parallelism, len(running))

        if not running:
            # Unreachable for a validated DAG; kept as an internal safeguard.
            raise SchedulerError("internal error: no runnable task but work remains")

        # Advance to the next completion time and finish *all* tasks that end
        # at that instant before selecting new tasks (rule 7).
        current_time = running[0][0]
        makespan = current_time
        while running and running[0][0] == current_time:
            _, task_id, worker = heapq.heappop(running)
            heapq.heappush(free_workers, worker)
            completed += 1
            for succ in successors[task_id]:
                pending[succ] -= 1
                if pending[succ] == 0:
                    ready.append(succ)

    return schedule, makespan, busy, max_parallelism


def build_result(tasks, max_workers):
    """Full pipeline after validation: simulate and assemble the output dict."""
    schedule, makespan, busy, max_parallelism = simulate(tasks, max_workers)
    task_list = sorted(schedule.values(), key=lambda e: (e["start"], e["id"]))
    utilization = []
    for worker in range(max_workers):
        ratio = busy[worker] / makespan if makespan > 0 else 0.0
        utilization.append(
            {
                "worker": worker,
                "busy": busy[worker],
                "utilization": round(ratio, 6),
            }
        )
    return {
        "tasks": task_list,
        "makespan": makespan,
        "critical_path": compute_critical_path(tasks),
        "utilization": utilization,
        "max_parallelism": max_parallelism,
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        prog="scheduler.py",
        description="Deterministic DAG task scheduler with limited workers.",
    )
    parser.add_argument("input", help="path to tasks.json")
    parser.add_argument("--out", required=True, help="path to write schedule.json")
    args = parser.parse_args(argv)

    try:
        with open(args.input, "r", encoding="utf-8") as handle:
            data = json.load(handle)
    except OSError as exc:
        print(f"ERROR: cannot read input file: {exc}", file=sys.stderr)
        return 1
    except json.JSONDecodeError as exc:
        print(f"ERROR: invalid JSON in '{args.input}': {exc}", file=sys.stderr)
        return 1

    try:
        max_workers, tasks = parse_input(data)
        result = build_result(tasks, max_workers)
    except SchedulerError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    # Serialize fully before touching the output file so that an error can
    # never leave a partial schedule.json behind.
    text = json.dumps(result, indent=2, ensure_ascii=False)
    try:
        with open(args.out, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(text + "\n")
    except OSError as exc:
        print(f"ERROR: cannot write output file: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
