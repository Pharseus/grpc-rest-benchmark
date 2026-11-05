import logging
import sys
from contextlib import asynccontextmanager
from fastapi import FastAPI
import uvicorn

from app.config import settings
from app.inference import model_manager, inference_scheduler
from app.grpc import create_grpc_server
from app.rest import router as rest_router

logging.basicConfig(
    level=getattr(logging, settings.LOG_LEVEL.upper(), logging.INFO),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("ai_service")

grpc_server = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    global grpc_server
    logger.info("Starting AI Service initialization...")

    # 1. Initialize model, processor, and execute deterministic warm-up
    model_manager.initialize()

    # 2. Start Shared Inference Scheduler
    logger.info("Starting Shared Inference Scheduler...")
    inference_scheduler.start()

    # 3. Start gRPC Server
    logger.info(f"Starting gRPC server on 0.0.0.0:{settings.AI_GRPC_PORT}...")
    grpc_server = create_grpc_server(port=settings.AI_GRPC_PORT)
    grpc_server.start()
    logger.info(f"gRPC server active and listening on port {settings.AI_GRPC_PORT}")

    yield

    # Shutdown sequence
    if grpc_server is not None:
        logger.info("Stopping gRPC server...")
        grpc_server.stop(grace=5)
        logger.info("gRPC server stopped.")
    
    logger.info("Stopping Shared Inference Scheduler...")
    inference_scheduler.stop()
    logger.info("Shared Inference Scheduler stopped.")

app = FastAPI(
    title="AI Inference Service",
    description="Microservice exposing REST and gRPC interfaces for ResNet-50 Image Classification",
    version="1.0.0",
    lifespan=lifespan
)

app.include_router(rest_router)

if __name__ == "__main__":
    uvicorn.run(
        "app.main:app",
        host="0.0.0.0",
        port=settings.AI_REST_PORT,
        log_level=settings.LOG_LEVEL.lower()
    )
