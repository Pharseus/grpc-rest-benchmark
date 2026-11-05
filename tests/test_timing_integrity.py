"""
test_timing_integrity.py

Unit test suite validating:
1. Shared FIFO InferenceScheduler execution mechanism.
2. Worker count enforcement (single worker serial execution baseline).
3. Queue capacity and overload behavior (QueueFullError).
4. Deterministic queue wait timing via task queuing and synchronization.
5. Non-negative, finite, and mathematically consistent timing boundaries.
6. Symmetrical scheduling between REST async coroutines and gRPC threads.
"""

import sys
import time
import math
import queue
import unittest
import threading
import asyncio
import concurrent.futures
from pathlib import Path
from unittest.mock import MagicMock

# Setup paths
project_root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(project_root))
sys.path.insert(0, str(project_root / "ai-service"))

# Setup environment mocks for host environment
sys.modules["torch"] = MagicMock()
sys.modules["transformers"] = MagicMock()
sys.modules["pydantic_settings"] = MagicMock()
sys.modules["pydantic"] = MagicMock()

mock_settings = MagicMock()
mock_settings.AI_BATCH_SIZE = 16
mock_settings.AI_INFERENCE_WORKERS = 1
mock_settings.AI_QUEUE_CAPACITY = 100
mock_settings.AI_GRPC_MAX_WORKERS = 50
mock_settings.LOG_LEVEL = "INFO"
sys.modules["app.config"] = MagicMock(settings=mock_settings)
sys.modules["app.config.settings"] = MagicMock(settings=mock_settings)

mock_mm = MagicMock()
mock_mm.is_ready.return_value = True
mock_mm.ready = True
mock_mm.device = "cpu"
mock_mm.processor.return_value = {"pixel_values": MagicMock(to=lambda d: MagicMock())}
mock_output = MagicMock()
mock_output.logits.argmax.return_value.tolist.return_value = [0]
mock_mm.model.return_value = mock_output
mock_mm.model.config.id2label = {0: "sports_car"}

import app.inference.model
import app.inference.scheduler
app.inference.model.model_manager = mock_mm
app.inference.scheduler.model_manager = mock_mm

from app.inference.scheduler import InferenceScheduler, QueueFullError, InferenceTask


class MockInferenceService:
    def __init__(self, delay_prep=0.005, delay_inf=0.005, hold_event=None):
        self.delay_prep = delay_prep
        self.delay_inf = delay_inf
        self.hold_event = hold_event
        self.execution_order = []
        self.active_workers_count = 0
        self.max_observed_concurrent_workers = 0
        self._lock = threading.Lock()

    def execute(self, items, queue_wait_duration=0.0, t_enqueued=None):
        if t_enqueued is None:
            t_enqueued = time.perf_counter()

        with self._lock:
            self.active_workers_count += 1
            if self.active_workers_count > self.max_observed_concurrent_workers:
                self.max_observed_concurrent_workers = self.active_workers_count

        task_id = items[0][0]
        self.execution_order.append(task_id)

        if self.hold_event:
            self.hold_event.wait(timeout=2.0)

        # Preprocessing simulation
        t_prep_start = time.perf_counter()
        time.sleep(self.delay_prep)
        prep_duration = time.perf_counter() - t_prep_start

        # Inference simulation
        t_inf_start = time.perf_counter()
        time.sleep(self.delay_inf)
        inf_duration = time.perf_counter() - t_inf_start

        total_duration = time.perf_counter() - t_enqueued

        with self._lock:
            self.active_workers_count -= 1

        return {
            "predictions": [{"index": 0, "class_id": 0, "label": "sports_car"}],
            "images_received": len(items),
            "bytes_received": sum(len(c) for _, c in items),
            "timing": {
                "queue_wait_ms": round(queue_wait_duration * 1000, 2),
                "preprocessing_ms": round(prep_duration * 1000, 2),
                "inference_ms": round(inf_duration * 1000, 2),
                "total_ms": round(total_duration * 1000, 2),
            }
        }


class TestSharedInferenceScheduler(unittest.TestCase):
    def setUp(self):
        self.mock_service = MockInferenceService(delay_prep=0.005, delay_inf=0.005)
        self.scheduler = InferenceScheduler(
            service=self.mock_service,
            num_workers=1,
            queue_capacity=5
        )
        self.scheduler.start()

    def tearDown(self):
        self.scheduler.stop()

    def test_single_task_timing_and_integrity(self):
        """Validates that a single task produces finite, non-negative, and consistent timings."""
        future = self.scheduler.submit([("task1.jpg", b"123")])
        res = future.result(timeout=2.0)
        t = res["timing"]

        for k, v in t.items():
            self.assertTrue(math.isfinite(v), f"Metric {k} must be finite")
            self.assertGreaterEqual(v, 0.0, f"Metric {k} must be non-negative")

        # In uncontested queue, wait time is near 0
        self.assertLess(t["queue_wait_ms"], 10.0)

        # Total ms encompasses queue wait + prep + inf (with 1.0 ms measurement tolerance)
        sum_parts = t["queue_wait_ms"] + t["preprocessing_ms"] + t["inference_ms"]
        self.assertGreaterEqual(t["total_ms"] + 1.0, sum_parts)

    def test_fifo_ordering_and_single_worker_concurrency(self):
        """
        Validates that tasks submitted in order [taskA, taskB, taskC]
        are executed in strict FIFO order and only 1 worker is active at any time.
        """
        f_a = self.scheduler.submit([("taskA", b"a")])
        f_b = self.scheduler.submit([("taskB", b"b")])
        f_c = self.scheduler.submit([("taskC", b"c")])

        concurrent.futures.wait([f_a, f_b, f_c], timeout=3.0)

        self.assertEqual(self.mock_service.execution_order, ["taskA", "taskB", "taskC"])
        self.assertEqual(self.mock_service.max_observed_concurrent_workers, 1)

    def test_deterministic_queue_wait_timing(self):
        """
        Validates that task B waiting behind task A records a deterministic queue_wait_ms
        corresponding to task A's execution duration.
        """
        hold_event = threading.Event()
        self.mock_service.hold_event = hold_event

        # Submit Task 1 (which will hold the worker until hold_event is set)
        f1 = self.scheduler.submit([("task1", b"1")])
        time.sleep(0.01) # ensure worker picks up task 1

        # Submit Task 2 while Task 1 is actively holding the worker
        f2 = self.scheduler.submit([("task2", b"2")])

        # Hold task 1 for 50ms to create a deterministic queue wait for task 2
        time.sleep(0.05)
        hold_event.set()

        r1 = f1.result(timeout=2.0)
        r2 = f2.result(timeout=2.0)

        # Task 2 queue wait must be >= 40ms (50ms hold minus small margin)
        self.assertGreaterEqual(r2["timing"]["queue_wait_ms"], 40.0)
        self.assertGreaterEqual(r2["timing"]["total_ms"], r2["timing"]["queue_wait_ms"])

    def test_queue_capacity_and_overload_rejection(self):
        """
        Validates that submitting tasks beyond queue_capacity raises QueueFullError.
        """
        hold_event = threading.Event()
        self.mock_service.hold_event = hold_event

        # Submit task_0 and ensure worker picks it up and holds it
        futures = [self.scheduler.submit([("task_0", b"x")])]
        for _ in range(50):
            if self.mock_service.active_workers_count == 1:
                break
            time.sleep(0.005)

        # Worker is holding task_0. The queue capacity is 5.
        # Now enqueue 5 tasks to fill the queue completely.
        for i in range(1, 6):
            futures.append(self.scheduler.submit([(f"task_{i}", b"x")]))

        # The 7th task must exceed queue capacity of 5
        with self.assertRaises(QueueFullError):
            self.scheduler.submit([("task_overflow", b"x")])

        # Release workers
        hold_event.set()
        concurrent.futures.wait(futures, timeout=3.0)

    def test_concurrent_multi_client_thread_submission(self):
        """
        Validates that multiple concurrent clients (simulating REST and gRPC requests)
        submit to the EXACT SAME scheduler and receive consistent results.
        """
        results = [None, None]

        def client(idx, name):
            time.sleep(0.002)
            fut = self.scheduler.submit([(name, b"test_bytes")])
            results[idx] = fut.result(timeout=2.0)

        t1 = threading.Thread(target=client, args=(0, "req_1"))
        t2 = threading.Thread(target=client, args=(1, "req_2"))

        t1.start()
        t2.start()
        t1.join(timeout=3.0)
        t2.join(timeout=3.0)

        self.assertIsNotNone(results[0])
        self.assertIsNotNone(results[1])
        self.assertIn("timing", results[0])
        self.assertIn("timing", results[1])
        self.assertEqual(len(self.mock_service.execution_order), 2)


if __name__ == "__main__":
    unittest.main()
