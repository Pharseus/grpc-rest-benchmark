import logging
import time
import torch
from PIL import Image
from transformers import AutoImageProcessor, AutoModelForImageClassification
from app.config import settings

logger = logging.getLogger("ai_service.model")

class ModelManager:
    _instance = None

    def __init__(self):
        self.processor = None
        self.model = None
        self.device = torch.device(settings.DEVICE)
        self.ready = False

    @classmethod
    def get_instance(cls):
        if cls._instance is None:
            cls._instance = ModelManager()
        return cls._instance

    def initialize(self):
        """
        Required startup sequence:
        1. Load Image Processor
        2. Load Pretrained Model
        3. Set Evaluation Mode
        4. Configure Inference Without Gradients
        5. Deterministic Warm-up
        6. READY
        """
        logger.info(f"Loading image processor for model: {settings.AI_MODEL}")
        self.processor = AutoImageProcessor.from_pretrained(
            settings.AI_MODEL,
            cache_dir=settings.MODEL_CACHE_DIR
        )

        logger.info(f"Loading pretrained model: {settings.AI_MODEL}")
        self.model = AutoModelForImageClassification.from_pretrained(
            settings.AI_MODEL,
            cache_dir=settings.MODEL_CACHE_DIR
        )

        # Set evaluation mode
        self.model.eval()
        self.model.to(self.device)

        # Execute deterministic warm-up
        self._warmup()

        self.ready = True
        logger.info("AI Service model initialization and warm-up complete. Service is READY.")

    def _warmup(self):
        """
        Deterministic warm-up using a dummy image through the exact same pipeline.
        """
        logger.info("Starting deterministic model warm-up...")
        start_time = time.perf_counter()
        
        # Create deterministic dummy 224x224 RGB image
        dummy_img = Image.new("RGB", (224, 224), color=(128, 128, 128))
        
        with torch.no_grad():
            inputs = self.processor(images=dummy_img, return_tensors="pt")
            inputs = {k: v.to(self.device) for k, v in inputs.items()}
            outputs = self.model(**inputs)
            _ = outputs.logits.argmax(dim=-1)

        warmup_duration_ms = (time.perf_counter() - start_time) * 1000
        logger.info(f"Model warm-up completed in {warmup_duration_ms:.2f} ms")

    def is_ready(self) -> bool:
        return self.ready and self.model is not None and self.processor is not None

model_manager = ModelManager.get_instance()
