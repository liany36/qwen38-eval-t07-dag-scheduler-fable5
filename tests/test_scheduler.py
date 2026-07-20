# Source model: Fable 5
"""Unit tests for scheduler.py (run with: python -m unittest -v)."""

import contextlib
import io
import json
import os
import re
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import scheduler  # noqa: E402

FIXTURES = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "fixtures"
)


def parse(data):
    return scheduler.parse_input(data)


def make_data(max_workers, tasks):
    return {"max_workers": max_workers, "tasks": tasks}


def task(task_id, duration, deps=()):
    return {"id": task_id, "duration": duration, "depends_on": list(deps)}


class CriticalRemainingTests(unittest.TestCase):
    def test_example_values(self):
        _, tasks = parse(
            make_data(
                2,
                [
                    task("design", 3),
                    task("frontend", 5, ["design"]),
                    task("backend", 4, ["design"]),
                    task("release", 2, ["frontend", "backend"]),
                ],
            )
        )
        crit = scheduler.compute_critical_remaining(tasks)
        self.assertEqual(
            crit, {"release": 2, "frontend": 7, "backend": 6, "design": 10}
        )

    def test_sink_task_equals_own_duration(self):
        _, tasks = parse(make_data(1, [task("only", 7)]))
        crit = scheduler.compute_critical_remaining(tasks)
        self.assertEqual(crit["only"], 7)


class PriorityTests(unittest.TestCase):
    def test_larger_critical_remaining_runs_first(self):
        # One worker: after "design", "frontend" (crit 7) must precede
        # "backend" (crit 6) even though "backend" comes first in the input.
        _, tasks = parse(
            make_data(
                1,
                [
                    task("design", 3),
                    task("backend", 4, ["design"]),
                    task("frontend", 5, ["design"]),
                    task("release", 2, ["frontend", "backend"]),
                ],
            )
        )
        schedule, makespan, _, _ = scheduler.simulate(tasks, 1)
        self.assertEqual(schedule["frontend"]["start"], 3)
        self.assertEqual(schedule["backend"]["start"], 8)
        self.assertEqual(makespan, 14)

    def test_tie_breaks_by_id_lexicographic(self):
        # "alpha" and "beta" have identical critical_remaining; "alpha" wins.
        _, tasks = parse(
            make_data(
                1,
                [
                    task("beta", 2),
                    task("alpha", 2),
                    task("merge", 1, ["alpha", "beta"]),
                ],
            )
        )
        schedule, _, _, _ = scheduler.simulate(tasks, 1)
        self.assertEqual(schedule["alpha"]["start"], 0)
        self.assertEqual(schedule["beta"]["start"], 2)


class CriticalPathTests(unittest.TestCase):
    def test_example_path(self):
        _, tasks = parse(
            make_data(
                2,
                [
                    task("design", 3),
                    task("frontend", 5, ["design"]),
                    task("backend", 4, ["design"]),
                    task("release", 2, ["frontend", "backend"]),
                ],
            )
        )
        self.assertEqual(
            scheduler.compute_critical_path(tasks),
            ["design", "frontend", "release"],
        )

    def test_tie_returns_lexicographically_smallest_sequence(self):
        # Paths [a, sink] and [b, sink] both have total duration 3.
        _, tasks = parse(
            make_data(
                2,
                [
                    task("b", 2),
                    task("a", 2),
                    task("sink", 1, ["a", "b"]),
                ],
            )
        )
        self.assertEqual(scheduler.compute_critical_path(tasks), ["a", "sink"])

    def test_tie_on_diverging_suffix(self):
        # From "root": root->x->end1 and root->y->end0 both total 6; the
        # lexicographically smaller full sequence is [root, x, end1].
        _, tasks = parse(
            make_data(
                2,
                [
                    task("root", 2),
                    task("x", 2, ["root"]),
                    task("y", 2, ["root"]),
                    task("end1", 2, ["x"]),
                    task("end0", 2, ["y"]),
                ],
            )
        )
        self.assertEqual(
            scheduler.compute_critical_path(tasks), ["root", "x", "end1"]
        )


class SimulationTests(unittest.TestCase):
    def test_example_full_schedule(self):
        _, tasks = parse(
            make_data(
                2,
                [
                    task("design", 3),
                    task("frontend", 5, ["design"]),
                    task("backend", 4, ["design"]),
                    task("release", 2, ["frontend", "backend"]),
                ],
            )
        )
        result = scheduler.build_result(tasks, 2)
        by_id = {entry["id"]: entry for entry in result["tasks"]}
        self.assertEqual(by_id["design"], {"id": "design", "start": 0, "finish": 3, "worker": 0})
        self.assertEqual(by_id["frontend"], {"id": "frontend", "start": 3, "finish": 8, "worker": 0})
        self.assertEqual(by_id["backend"], {"id": "backend", "start": 3, "finish": 7, "worker": 1})
        self.assertEqual(by_id["release"], {"id": "release", "start": 8, "finish": 10, "worker": 0})
        self.assertEqual(result["makespan"], 10)
        self.assertEqual(result["max_parallelism"], 2)
        self.assertEqual(
            result["utilization"],
            [
                {"worker": 0, "busy": 10, "utilization": 1.0},
                {"worker": 1, "busy": 4, "utilization": 0.4},
            ],
        )

    def test_simultaneous_completion_batches_before_selection(self):
        # "a" and "b" both finish at t=3. Rule 7: complete both, then pick
        # among {c, d} by critical_remaining, so "d" (crit 5) gets worker 0.
        _, tasks = parse(
            make_data(
                2,
                [
                    task("a", 3),
                    task("b", 3),
                    task("c", 1, ["a"]),
                    task("d", 5, ["b"]),
                ],
            )
        )
        schedule, makespan, _, _ = scheduler.simulate(tasks, 2)
        self.assertEqual(schedule["c"]["start"], 3)
        self.assertEqual(schedule["d"]["start"], 3)
        self.assertEqual(schedule["d"]["worker"], 0)
        self.assertEqual(schedule["c"]["worker"], 1)
        self.assertEqual(makespan, 8)

    def test_worker_assignment_uses_lowest_free_index(self):
        _, tasks = parse(
            make_data(3, [task("a", 2), task("b", 2), task("c", 2)])
        )
        schedule, _, _, parallelism = scheduler.simulate(tasks, 3)
        self.assertEqual(schedule["a"]["worker"], 0)
        self.assertEqual(schedule["b"]["worker"], 1)
        self.assertEqual(schedule["c"]["worker"], 2)
        self.assertEqual(parallelism, 3)

    def test_max_parallelism_limited_by_workers(self):
        _, tasks = parse(
            make_data(2, [task("a", 2), task("b", 2), task("c", 2)])
        )
        _, makespan, _, parallelism = scheduler.simulate(tasks, 2)
        self.assertEqual(parallelism, 2)
        self.assertEqual(makespan, 4)

    def test_never_exceeds_max_workers_and_respects_deps(self):
        _, tasks = parse(
            make_data(
                2,
                [
                    task("setup", 2),
                    task("api", 6, ["setup"]),
                    task("ui", 5, ["setup"]),
                    task("docs", 3, ["setup"]),
                    task("qa", 4, ["api", "ui"]),
                    task("ship", 1, ["qa", "docs"]),
                ],
            )
        )
        schedule, makespan, _, _ = scheduler.simulate(tasks, 2)
        # Dependencies respected.
        for task_id, entry in schedule.items():
            for dep in tasks[task_id]["depends_on"]:
                self.assertGreaterEqual(entry["start"], schedule[dep]["finish"])
        # Concurrency never exceeds 2 at any instant.
        for t in range(makespan):
            active = sum(
                1 for e in schedule.values() if e["start"] <= t < e["finish"]
            )
            self.assertLessEqual(active, 2)
        # No two tasks overlap on the same worker.
        for a in schedule.values():
            for b in schedule.values():
                if a["id"] < b["id"] and a["worker"] == b["worker"]:
                    self.assertTrue(
                        a["finish"] <= b["start"] or b["finish"] <= a["start"]
                    )


class DeterminismTests(unittest.TestCase):
    def test_input_order_does_not_matter(self):
        base_tasks = [
            task("design", 3),
            task("frontend", 5, ["design"]),
            task("backend", 4, ["design"]),
            task("release", 2, ["frontend", "backend"]),
            task("docs", 1, ["design"]),
        ]
        _, tasks_a = parse(make_data(2, base_tasks))
        _, tasks_b = parse(make_data(2, list(reversed(base_tasks))))
        result_a = scheduler.build_result(tasks_a, 2)
        result_b = scheduler.build_result(tasks_b, 2)
        self.assertEqual(result_a, result_b)

    def test_repeated_runs_are_identical(self):
        _, tasks = parse(
            make_data(
                2,
                [
                    task("a", 3),
                    task("b", 3),
                    task("c", 1, ["a"]),
                    task("d", 5, ["b"]),
                ],
            )
        )
        first = scheduler.build_result(tasks, 2)
        second = scheduler.build_result(tasks, 2)
        self.assertEqual(first, second)


class OutputFormatTests(unittest.TestCase):
    def test_tasks_sorted_by_start_then_id(self):
        _, tasks = parse(
            make_data(
                2,
                [
                    task("z", 2),
                    task("a", 2),
                    task("m", 1, ["a", "z"]),
                ],
            )
        )
        result = scheduler.build_result(tasks, 2)
        keys = [(entry["start"], entry["id"]) for entry in result["tasks"]]
        self.assertEqual(keys, sorted(keys))


class CliTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.dir = self._tmp.name

    def _write_input(self, content, name="tasks.json"):
        path = os.path.join(self.dir, name)
        with open(path, "w", encoding="utf-8") as handle:
            if isinstance(content, str):
                handle.write(content)
            else:
                json.dump(content, handle)
        return path

    def _run(self, input_path):
        out_path = os.path.join(self.dir, "schedule.json")
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            code = scheduler.main([input_path, "--out", out_path])
        return code, stderr.getvalue(), out_path

    def test_successful_run_writes_valid_schedule(self):
        input_path = os.path.join(FIXTURES, "normal.json")
        code, stderr, out_path = self._run(input_path)
        self.assertEqual(code, 0)
        self.assertEqual(stderr, "")
        with open(out_path, "r", encoding="utf-8") as handle:
            result = json.load(handle)
        self.assertEqual(
            set(result),
            {"tasks", "makespan", "critical_path", "utilization", "max_parallelism"},
        )
        self.assertEqual(len(result["tasks"]), 4)

    def _assert_error(self, content, message_fragment):
        input_path = self._write_input(content)
        code, stderr, out_path = self._run(input_path)
        self.assertNotEqual(code, 0)
        self.assertIn(message_fragment, stderr)
        self.assertFalse(
            os.path.exists(out_path), "no schedule.json may be written on error"
        )
        return stderr

    def test_broken_json(self):
        self._assert_error("{not valid json", "invalid JSON")

    def test_missing_max_workers(self):
        self._assert_error({"tasks": []}, "max_workers")

    def test_missing_tasks_field(self):
        self._assert_error({"max_workers": 1}, "tasks")

    def test_missing_task_subfield(self):
        self._assert_error(
            {"max_workers": 1, "tasks": [{"id": "a", "duration": 1}]},
            "depends_on",
        )

    def test_max_workers_wrong_type(self):
        self._assert_error(make_data("2", [task("a", 1)]), "integer")

    def test_max_workers_bool_rejected(self):
        self._assert_error(make_data(True, [task("a", 1)]), "integer")

    def test_max_workers_zero(self):
        self._assert_error(make_data(0, [task("a", 1)]), "greater than 0")

    def test_task_id_wrong_type(self):
        self._assert_error(make_data(1, [task(123, 1)]), "non-empty string")

    def test_task_id_empty(self):
        self._assert_error(make_data(1, [task("", 1)]), "non-empty string")

    def test_duplicate_task_id(self):
        self._assert_error(
            make_data(1, [task("a", 1), task("a", 2)]), "duplicate task id"
        )

    def test_duration_zero(self):
        self._assert_error(make_data(1, [task("a", 0)]), "greater than 0")

    def test_duration_negative(self):
        self._assert_error(make_data(1, [task("a", -3)]), "greater than 0")

    def test_duration_float(self):
        self._assert_error(make_data(1, [task("a", 1.5)]), "integer")

    def test_depends_on_wrong_type(self):
        self._assert_error(
            make_data(1, [{"id": "a", "duration": 1, "depends_on": "b"}]),
            "array of strings",
        )

    def test_unknown_dependency(self):
        self._assert_error(
            make_data(1, [task("a", 1, ["ghost"])]), "unknown task 'ghost'"
        )

    def test_self_dependency(self):
        self._assert_error(
            make_data(1, [task("a", 1, ["a"])]), "depends on itself"
        )

    def test_cycle_reports_actual_cycle_sequence(self):
        stderr = self._assert_error(
            make_data(
                1,
                [
                    task("a", 1, ["b"]),
                    task("b", 1, ["c"]),
                    task("c", 1, ["a"]),
                ],
            ),
            "cycle",
        )
        match = re.search(r"cycle detected: (\S+(?: -> \S+)+)", stderr)
        self.assertIsNotNone(match, f"no cycle sequence in stderr: {stderr!r}")
        ids = match.group(1).split(" -> ")
        self.assertGreaterEqual(len(ids), 3)
        self.assertEqual(ids[0], ids[-1], "sequence must return to its start")
        deps = {"a": ["b"], "b": ["c"], "c": ["a"]}
        for current, nxt in zip(ids, ids[1:]):
            self.assertIn(
                nxt, deps[current], f"'{current}' does not depend on '{nxt}'"
            )

    def test_error_fixtures(self):
        for name in ("unknown_dep.json", "cycle.json", "self_dep.json"):
            with self.subTest(fixture=name):
                code, stderr, out_path = self._run(os.path.join(FIXTURES, name))
                self.assertNotEqual(code, 0)
                self.assertTrue(stderr.startswith("ERROR:"))
                self.assertFalse(os.path.exists(out_path))


if __name__ == "__main__":
    unittest.main()
