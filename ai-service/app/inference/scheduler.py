import queue
import time
import logging
import threading
import concurrent.futures
from typing import List, Tuple, Dict, Any, Optional

from app.config import settings
import app.inference.model

logger = logging.getLogger("ai_service.scheduler")

class QueueFullError(Exception):
    """Raised when the shared inference execution queue exceeds configured capacity."""
    pass

class InferenceTask:
    """Represents an inference task waiting in the shared FIFO execution queue."""
    def __init__(self, items: List[Tuple[str, bytes]]):
        self.items = items
        self.t_enqueued = time.perf_counter()
        self.future = concurrent.futures.Future()

class InferenceScheduler:
    """
    Shared FIFO Execution Scheduler.
    Maintains a single shared queue and fixed pool of inference worker threads,
    guaranteeing identical scheduling, queuing, and admission policies for both
    REST and gRPC protocol adapters.
    """
    def __init__(
        self,
        service=None,
        num_workers: Optional[int] = None,
        queue_capacity: Optional[int] = None
    ):
        self.service = service
        self.num_workers = num_workers if num_workers is not None else settings.AI_INFERENCE_WORKERS
        self.queue_capacity = queue_capacity if queue_capacity is not None else settings.AI_QUEUE_CAPACITY
        self._queue = queue.Queue(maxsize=self.queue_capacity)
        self._workers: List[threading.Thread] = []
        self._running = False
        self._lock = threading.Lock()

    def set_service(self, service):
        self.service = service

    def start(self):
        with self._lock:
            if self._running:
                return
            self._running = True
            for i in range(self.num_workers):
                worker_thread = threading.Thread(
                    target=self._worker_loop,
                    name=f"InferenceWorker-{i+1}",
                    daemon=True
                )
                worker_thread.start()
                self._workers.append(worker_thread)
            logger.info(
                f"InferenceScheduler active: {self.num_workers} worker(s), queue capacity {self.queue_capacity} (FIFO)"
            )

    def stop(self):
        with self._lock:
            self._running = False

    def is_ready(self) -> bool:
        return app.inference.model.model_manager.is_ready() and self._running

    def submit(self, items: List[Tuple[str, bytes]]) -> concurrent.futures.Future:
        """
        Enqueues an inference task into the shared FIFO queue.
        Both REST and gRPC adapters must submit through this method.
        Raises QueueFullError if queue capacity is reached.
        """
        if not app.inference.model.model_manager.is_ready():
            raise RuntimeError("Model is not ready. Service is still initializing or warm-up failed.")

        task = InferenceTask(items)
        try:
            self._queue.put_nowait(task)
        except queue.Full:
            logger.warning(
                f"Inference queue capacity exceeded ({self.queue_capacity}). Rejecting request."
            )
            raise QueueFullError("Shared inference queue is full")

        return task.future

    def _worker_loop(self):
        while self._running:
            try:
                task = self._queue.get(timeout=0.5)
            except queue.Empty:
                continue

            if task is None:
                self._queue.task_done()
                continue

            try:
                t_worker_start = time.perf_counter()
                queue_wait_duration = t_worker_start - task.t_enqueued
                
                # Execute inference on the shared inference service
                result = self.service.execute(
                    task.items,
                    queue_wait_duration=queue_wait_duration,
                    t_enqueued=task.t_enqueued
                )
                task.future.set_result(result)
            except Exception as e:
                logger.error(f"Error executing inference task in worker: {e}", exc_info=True)
                task.future.set_exception(e)
            finally:
                self._queue.task_done()

# Global shared scheduler instance
inference_scheduler = InferenceScheduler()

