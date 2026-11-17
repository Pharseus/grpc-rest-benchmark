import time
import asyncio
from typing import List
from fastapi import APIRouter, UploadFile, File, HTTPException, status
from fastapi.responses import JSONResponse

from app.inference import inference_service, model_manager, inference_scheduler, QueueFullError

router = APIRouter()

@router.get("/health")
def health():
    return {"status": "ok"}

@router.get("/ready")
def readiness():
    if not inference_scheduler.is_ready():
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Model is not ready or warming up"
        )
    return {"status": "ready", "model": model_manager.ready}

@router.post("/predict")
async def predict_rest(images: List[UploadFile] = File(...)):
    """
    REST endpoint receiving binary image uploads via multipart/form-data.
    Materializes binary input and submits to the SharedInferenceScheduler.

    Timing Boundary Note:
    - FastAPI/Starlette + python-multipart parses the multipart/form-data HTTP body
      BEFORE this endpoint handler executes.
    - `adapter_input_materialization_ms` measures reading already-parsed UploadFile
      streams (`await file.read()`) into in-memory bytes, NOT wire deserialization.
    - `handler_processing_ms` stops BEFORE `JSONResponse` serialization and socket I/O,
      and is NOT boundary-equivalent to gRPC `handler_processing_ms`.
    """
    t_handler_start = time.perf_counter()
    if not images:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="No images provided in request"
        )

    # Adapter input materialization: read already-parsed multipart UploadFile streams into in-memory bytes
    t_mat_start = time.perf_counter()
    items = []
    for file in images:
        content = await file.read()
        items.append((file.filename, content))
    mat_duration_ms = round((time.perf_counter() - t_mat_start) * 1000, 2)

    # Submit task to shared FIFO scheduler
    try:
        future = inference_scheduler.submit(items)
    except QueueFullError:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Inference queue is full"
        )

    # Non-blocking await on the shared inference task future
    try:
        result = await asyncio.wrap_future(future)
        if "timing" in result:
            result["timing"]["adapter_input_materialization_ms"] = mat_duration_ms
            # DEPRECATED backward-compatible alias (does NOT measure wire multipart deserialization)
            result["timing"]["deserialization_ms"] = mat_duration_ms
            
            # Handler processing duration measured before returning JSONResponse
            # (excludes multipart parsing before handler entry, JSONResponse.render(), and socket I/O)
            handler_proc_ms = round((time.perf_counter() - t_handler_start) * 1000, 2)
            result["timing"]["handler_processing_ms"] = handler_proc_ms
            # DEPRECATED backward-compatible alias for handler_processing_ms
            result["timing"]["server_processing_ms"] = handler_proc_ms
        return JSONResponse(content=result)
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Inference error: {str(e)}"
        )

