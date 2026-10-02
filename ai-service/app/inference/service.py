import io
import time
import logging
import threading
from typing import List, Tuple, Dict, Any
from PIL import Image
import torch

from app.config import settings
from app.inference.model import model_manager

logger = logging.getLogger("ai_service.inference")

class SharedInferenceService:
    """
    Shared inference service called identically by both REST and gRPC adapters.
    Ensures strict fairness, equivalent decoding, preprocessing, batching, and inference.
    """

    def __init__(self):
        self._lock = threading.Lock()

    def predict(self, items: List[Tuple[str, bytes]]) -> Dict[str, Any]:
        """
        Executes end-to-end inference on in-memory image bytes.
        
        Args:
            items: List of (filename, raw_bytes)
            
        Returns:
            Dict containing predictions, images_received, bytes_received, and diagnostic timing.
        """
        if not model_manager.is_ready():
            raise RuntimeError("Model is not ready. Service is still initializing or warm-up failed.")

        with self._lock:
            total_start = time.perf_counter()
            
            images_received = len(items)
            bytes_received = sum(len(content) for _, content in items)

            # 1. Image Decoding and Preprocessing
            prep_start = time.perf_counter()
            decoded_images = []
            for filename, content in items:
                # Decode in-memory without saving to disk
                img = Image.open(io.BytesIO(content)).convert("RGB")
                decoded_images.append(img)

            # Preprocess using HuggingFace processor
            processor = model_manager.processor
            model = model_manager.model
            device = model_manager.device
            batch_size = settings.AI_BATCH_SIZE

            all_predictions = []
            prep_duration = time.perf_counter() - prep_start

            # 2. Inference in configured batches
            inf_start = time.perf_counter()
            with torch.no_grad():
                for i in range(0, images_received, batch_size):
                    batch_imgs = decoded_images[i : i + batch_size]
                    
                    # Transform batch to model inputs
                    inputs = processor(images=batch_imgs, return_tensors="pt")
                    inputs = {k: v.to(device) for k, v in inputs.items()}
                    
                    outputs = model(**inputs)
                    preds = outputs.logits.argmax(dim=-1).tolist()
                    
                    for offset, class_id in enumerate(preds):
                        global_idx = i + offset
                        label = model.config.id2label.get(class_id, f"CLASS_{class_id}")
                        all_predictions.append({
                            "index": global_idx,
                            "class_id": int(class_id),
                            "label": str(label)
                        })

            inf_duration = time.perf_counter() - inf_start
            total_duration = time.perf_counter() - total_start

            return {
                "predictions": all_predictions,
                "images_received": images_received,
                "bytes_received": bytes_received,
                "timing": {
                    "preprocessing_ms": round(prep_duration * 1000, 2),
                    "inference_ms": round(inf_duration * 1000, 2),
                    "total_ms": round(total_duration * 1000, 2)
                }
            }

inference_service = SharedInferenceService()
