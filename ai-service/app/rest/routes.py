from typing import List
from fastapi import APIRouter, UploadFile, File, HTTPException, status
from fastapi.responses import JSONResponse

from app.inference import inference_service, model_manager

router = APIRouter()

@router.get("/health")
def health():
    return {"status": "ok"}

@router.get("/ready")
def readiness():
    if not model_manager.is_ready():
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Model is not ready or warming up"
        )
    return {"status": "ready", "model": model_manager.ready}

@router.post("/predict")
async def predict_rest(images: List[UploadFile] = File(...)):
    """
    REST endpoint receiving binary image uploads via multipart/form-data.
    Delegates directly to SharedInferenceService.
    """
    if not images:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="No images provided in request"
        )

    # Read binary bytes into memory
    items = []
    for file in images:
        content = await file.read()
        items.append((file.filename, content))

    try:
        result = inference_service.predict(items)
        return JSONResponse(content=result)
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Inference error: {str(e)}"
        )
