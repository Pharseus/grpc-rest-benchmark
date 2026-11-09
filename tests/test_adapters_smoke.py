"""
test_adapters_smoke.py

Smoke test verifying that both REST and gRPC adapters:
1. Genuinely route through the shared InferenceScheduler.
2. Accept image payload inputs and return equivalent prediction results.
3. Map shared queue overload to protocol-appropriate errors (HTTP 503 vs gRPC RESOURCE_EXHAUSTED).
4. Expose symmetrical, non-negative, finite timing fields:
   - adapter_input_materialization_ms
   - queue_wait_ms
   - preprocessing_ms
   - inference_ms
   - total_ms
   - handler_processing_ms
5. Maintain mathematical boundary consistency without double counting.
"""

import sys
import math
import asyncio
import grpc
from pathlib import Path
from unittest.mock import MagicMock, AsyncMock, patch

# Add project root and ai-service to path
project_root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(project_root))
sys.path.insert(0, str(project_root / "ai-service"))

# Setup environment mocks for host environment missing heavy Docker ML packages
sys.modules["torch"] = MagicMock()
sys.modules["transformers"] = MagicMock()
sys.modules["pydantic_settings"] = MagicMock()
sys.modules["pydantic"] = MagicMock()

# Mock FastAPI for REST adapter testing
def passthrough_decorator(*args, **kwargs):
    def decorator(fn):
        return fn
    return decorator

class MockHTTPException(Exception):
    def __init__(self, status_code, detail=None):
        self.status_code = status_code
        self.detail = detail
        super().__init__(f"HTTP {status_code}: {detail}")

mock_fastapi = MagicMock()
mock_router = MagicMock()
mock_router.get = passthrough_decorator
mock_router.post = passthrough_decorator
mock_fastapi.APIRouter = lambda *args, **kwargs: mock_router
mock_fastapi.UploadFile = MagicMock
mock_fastapi.File = MagicMock(return_value=None)
mock_fastapi.HTTPException = MockHTTPException
mock_fastapi.status = MagicMock(
    HTTP_400_BAD_REQUEST=400,
    HTTP_500_INTERNAL_SERVER_ERROR=500,
    HTTP_503_SERVICE_UNAVAILABLE=503
)
mock_fastapi.responses = MagicMock(JSONResponse=lambda content: content)
sys.modules["fastapi"] = mock_fastapi
sys.modules["fastapi.responses"] = mock_fastapi.responses

# Mock application settings
mock_settings = MagicMock()
mock_settings.AI_BATCH_SIZE = 16
mock_settings.AI_INFERENCE_WORKERS = 1
mock_settings.AI_QUEUE_CAPACITY = 100
mock_settings.AI_GRPC_PORT = 50051
mock_settings.AI_GRPC_MAX_WORKERS = 50
mock_settings.LOG_LEVEL = "INFO"
sys.modules["app.config"] = MagicMock(settings=mock_settings)
sys.modules["app.config.settings"] = MagicMock(settings=mock_settings)

# Mock model manager
mock_mm = MagicMock()
mock_mm.is_ready.return_value = True
mock_mm.ready = True
mock_mm.device = "cpu"
mock_mm.processor.return_value = {"pixel_values": MagicMock(to=lambda d: MagicMock())}
mock_output = MagicMock()

def mock_argmax_tolist():
    call_args = mock_mm.processor.call_args
    if call_args and "images" in call_args.kwargs:
        return [0] * len(call_args.kwargs["images"])
    return [0, 0]

mock_output.logits.argmax.return_value.tolist.side_effect = mock_argmax_tolist
mock_mm.model.return_value = mock_output
mock_mm.model.config.id2label = {0: "sports_car"}

import app.inference.model
import app.inference.service
import app.inference.scheduler

app.inference.model.model_manager = mock_mm
from app.inference.scheduler import inference_scheduler, QueueFullError
from app.inference.service import inference_service

# Ensure scheduler is started
inference_scheduler.start()

import PIL.Image
PIL.Image.open = MagicMock(return_value=MagicMock(convert=lambda mode: MagicMock()))


def test_grpc_adapter():
    print("=" * 60)
    print("1. Testing gRPC Adapter (PredictionServicer)")
    print("=" * 60)
    from proto import prediction_pb2
    from app.grpc.servicer import PredictionServicer

    servicer = PredictionServicer()
    req = prediction_pb2.PredictionRequest(
        images=[
            prediction_pb2.ImagePayload(filename="test1.jpg", content=b"bytes_1"),
            prediction_pb2.ImagePayload(filename="test2.jpg", content=b"bytes_2")
        ]
    )

    ctx = MagicMock()
    resp = servicer.Predict(req, ctx)

    assert resp.images_received == 2, f"Expected 2 images, got {resp.images_received}"
    assert len(resp.predictions) == 2, f"Expected 2 predictions, got {len(resp.predictions)}"
    assert resp.predictions[0].label == "sports_car"
    
    t = resp.timing
    fields = {
        "preprocessing_ms": t.preprocessing_ms,
        "inference_ms": t.inference_ms,
        "total_ms": t.total_ms,
        "adapter_input_materialization_ms": t.adapter_input_materialization_ms,
        "queue_wait_ms": t.queue_wait_ms,
        "handler_processing_ms": t.handler_processing_ms
    }

    print("  Received diagnostic timing fields:")
    for k, v in fields.items():
        print(f"    - {k}: {v:.2f} ms")
        assert math.isfinite(v), f"Field {k} must be finite"
        assert v >= 0.0, f"Field {k} must be non-negative"

    # Mathematical consistency checks (with 1.0ms precision tolerance)
    assert t.total_ms + 1.0 >= t.queue_wait_ms + t.preprocessing_ms + t.inference_ms, "total_ms must encompass queue + prep + inf"
    assert t.handler_processing_ms + 1.0 >= t.adapter_input_materialization_ms + t.total_ms, "handler_processing_ms must encompass mat + total"
    
    # Overload error mapping test
    with patch.object(inference_scheduler, "submit", side_effect=QueueFullError("Shared inference queue is full")):
        ctx_overload = MagicMock()
        servicer.Predict(req, ctx_overload)
        ctx_overload.abort.assert_called_with(grpc.StatusCode.RESOURCE_EXHAUSTED, "Shared inference queue is full")
        print("  [PASS] gRPC overload mapped to StatusCode.RESOURCE_EXHAUSTED successfully!")

    print("  [PASS] gRPC Adapter timing boundaries and fields verified successfully!\n")
    return resp


def _run_coroutine_sync(coro):
    """
    Runs an async coroutine to completion without requiring Windows AF_INET
    loopback socketpair creation when executing inside a network-isolated sandbox.
    Waits for any concurrent.futures.Future before resuming the coroutine.
    """
    try:
        while True:
            yielded = coro.send(None)
            # If the coroutine awaits an asyncio.Future wrapping a concurrent.futures.Future,
            # wait briefly for the background worker thread to complete.
            if hasattr(yielded, "done") and not yielded.done():
                import time
                deadline = time.perf_counter() + 5.0
                while not yielded.done() and time.perf_counter() < deadline:
                    time.sleep(0.001)
    except StopIteration as stop:
        return stop.value


def test_rest_adapter():
    print("=" * 60)
    print("2. Testing REST Adapter (predict_rest)")
    print("=" * 60)
    from app.rest.routes import predict_rest

    file1 = MagicMock()
    file1.filename = "test1.jpg"
    file1.read = AsyncMock(return_value=b"bytes_1")

    file2 = MagicMock()
    file2.filename = "test2.jpg"
    file2.read = AsyncMock(return_value=b"bytes_2")

    # Patch asyncio.wrap_future to await the underlying concurrent.futures.Future synchronously
    async def _direct_wrap_future(fut):
        return fut.result(timeout=5.0)

    with patch("asyncio.wrap_future", side_effect=_direct_wrap_future):
        result = _run_coroutine_sync(predict_rest(images=[file1, file2]))

    assert result["images_received"] == 2, f"Expected 2 images, got {result['images_received']}"
    assert len(result["predictions"]) == 2, f"Expected 2 predictions, got {len(result['predictions'])}"
    assert result["predictions"][0]["label"] == "sports_car"

    t = result["timing"]
    print("  Received diagnostic timing fields:")
    for k, v in t.items():
        print(f"    - {k}: {v} ms")
        assert math.isfinite(v), f"Field {k} must be finite"
        assert v >= 0.0, f"Field {k} must be non-negative"

    required_keys = [
        "adapter_input_materialization_ms", "deserialization_ms",
        "queue_wait_ms", "preprocessing_ms", "inference_ms",
        "total_ms", "handler_processing_ms", "server_processing_ms"
    ]
    for rk in required_keys:
        assert rk in t, f"Key {rk} must be in timing dict"

    assert t["total_ms"] + 1.0 >= t["queue_wait_ms"] + t["preprocessing_ms"] + t["inference_ms"], "total_ms must encompass queue + prep + inf"
    assert t["handler_processing_ms"] + 1.0 >= t["adapter_input_materialization_ms"] + t["total_ms"], "handler_processing_ms must encompass mat + total"
    
    # Overload error mapping test
    with patch.object(inference_scheduler, "submit", side_effect=QueueFullError("Shared inference queue is full")):
        try:
            _run_coroutine_sync(predict_rest(images=[file1, file2]))
            assert False, "Should have raised MockHTTPException(503)"
        except MockHTTPException as he:
            assert he.status_code == 503, f"Expected status 503, got {he.status_code}"
            print(f"  [PASS] REST overload mapped to HTTP {he.status_code} ({he.detail}) successfully!")

    print("  [PASS] REST Adapter timing boundaries and fields verified successfully!\n")
    return result


if __name__ == "__main__":
    grpc_resp = test_grpc_adapter()
    rest_resp = test_rest_adapter()
    
    # Equivalence check
    print("=" * 60)
    print("3. Validating Cross-Protocol Prediction Equivalence")
    print("=" * 60)
    assert grpc_resp.images_received == rest_resp["images_received"]
    assert len(grpc_resp.predictions) == len(rest_resp["predictions"])
    assert grpc_resp.predictions[0].class_id == rest_resp["predictions"][0]["class_id"]
    assert grpc_resp.predictions[0].label == rest_resp["predictions"][0]["label"]
    print("  [PASS] Both REST and gRPC return equivalent logical predictions!")
    print("ALL ADAPTER SMOKE TESTS COMPLETED SUCCESSFULLY!")
