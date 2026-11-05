import io
import time
import logging
from typing import List, Tuple, Dict, Any, Optional
from PIL import Image
import torch

from app.config import settings
import app.inference.model
from app.inference.scheduler import inference_scheduler

logger = logging.getLogger("ai_service.inference")

class SharedInferenceService:
    """
    Shared inference service called identically by the shared inference scheduler.
    Ensures strict fairness, equivalent decoding, preprocessing, batching, and inference.
    """

    def execute(
        self,
        items: List[Tuple[str, bytes]],
        queue_wait_duration: float = 0.0,
        t_enqueued: Optional[float] = None
    ) -> Dict[str, Any]:
        """
        Executes end-to-end inference on in-memory image bytes.
        Called exclusively by worker threads in the Shared Inference Scheduler.
        
        Args:
            items: List of (filename, raw_bytes)
            queue_wait_duration: Time in seconds spent waiting in the shared queue
            t_enqueued: Monotonic timestamp when the task was admitted to the queue
            
        Returns:
            Dict containing predictions, images_received, bytes_received, and diagnostic timing.
        """
        if not app.inference.model.model_manager.is_ready():
            raise RuntimeError("Model is not ready. Service is still initializing or warm-up failed.")

        if t_enqueued is None:
            t_enqueued = time.perf_counter()

        images_received = len(items)
        bytes_received = sum(len(content) for _, content in items)

        # 1. Preprocessing: in-memory Pillow image decoding + Hugging Face processor batch encoding + device transfer
        prep_start = time.perf_counter()
        decoded_images = []
        for filename, content in items:
            # Decode in-memory without saving to disk
            img = Image.open(io.BytesIO(content)).convert("RGB")
            decoded_images.append(img)

        mm = app.inference.model.model_manager
        processor = mm.processor
        model = mm.model
        device = mm.device
        batch_size = settings.AI_BATCH_SIZE

        all_predictions = []
        batches = []
        for i in range(0, images_received, batch_size):
            batch_imgs = decoded_images[i : i + batch_size]
            inputs = processor(images=batch_imgs, return_tensors="pt")
            inputs = {k: v.to(device) for k, v in inputs.items()}
            batches.append((i, inputs))
        prep_duration = time.perf_counter() - prep_start

        # 2. Inference: model forward pass & prediction extraction
        inf_start = time.perf_counter()
        with torch.no_grad():
            for i, inputs in batches:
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
        total_duration = time.perf_counter() - t_enqueued

        return {
            "predictions": all_predictions,
            "images_received": images_received,
            "bytes_received": bytes_received,
            "timing": {
                "queue_wait_ms": round(queue_wait_duration * 1000, 2),
                "preprocessing_ms": round(prep_duration * 1000, 2),
                "inference_ms": round(inf_duration * 1000, 2),
                "total_ms": round(total_duration * 1000, 2)
            }
        }

    def predict(self, items: List[Tuple[str, bytes]]) -> Dict[str, Any]:
        """
        Synchronous entrypoint routing through the shared inference scheduler.
        Ensures no caller can bypass the shared execution queue.
        """
        future = inference_scheduler.submit(items)
        return future.result()

inference_service = SharedInferenceService()
inference_scheduler.set_service(inference_service)
