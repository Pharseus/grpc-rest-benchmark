import time
import logging
import grpc
from concurrent import futures

from proto import prediction_pb2, prediction_pb2_grpc
from app.inference import inference_service, model_manager
from app.config import settings

logger = logging.getLogger("ai_service.grpc")

class PredictionServicer(prediction_pb2_grpc.PredictionServiceServicer):
    """
    gRPC Adapter implementing PredictionService.
    Converts incoming Protobuf PredictionRequest into internal format
    and invokes the identical SharedInferenceService.
    """

    def Predict(self, request: prediction_pb2.PredictionRequest, context: grpc.ServicerContext) -> prediction_pb2.PredictionResponse:
        if not model_manager.is_ready():
            context.abort(grpc.StatusCode.UNAVAILABLE, "AI model is warming up or not ready")

        if not request.images:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "No images provided in PredictionRequest")

        # Convert Protobuf images (filename, bytes content) with unpacking stopwatch
        t0 = time.perf_counter()
        items = [(img.filename, img.content) for img in request.images]
        deser_ms = round((time.perf_counter() - t0) * 1000, 2)

        try:
            result = inference_service.predict(items)
        except Exception as e:
            logger.error(f"Inference error in gRPC servicer: {e}", exc_info=True)
            context.abort(grpc.StatusCode.INTERNAL, f"Inference execution failed: {str(e)}")

        predictions = [
            prediction_pb2.Prediction(
                index=p["index"],
                class_id=p["class_id"],
                label=p["label"]
            )
            for p in result["predictions"]
        ]

        server_total_ms = round(result["timing"]["total_ms"] + deser_ms, 2)
        timing = prediction_pb2.DiagnosticTiming(
            preprocessing_ms=result["timing"]["preprocessing_ms"],
            inference_ms=result["timing"]["inference_ms"],
            total_ms=server_total_ms
        )

        return prediction_pb2.PredictionResponse(
            predictions=predictions,
            images_received=result["images_received"],
            bytes_received=result["bytes_received"],
            timing=timing
        )

def create_grpc_server(port: int = None, max_workers: int = 10) -> grpc.Server:
    if port is None:
        port = settings.AI_GRPC_PORT

    # Large message size options to accommodate multi-image payloads up to 100MB
    MAX_MESSAGE_LENGTH = 100 * 1024 * 1024
    options = [
        ('grpc.max_send_message_length', MAX_MESSAGE_LENGTH),
        ('grpc.max_receive_message_length', MAX_MESSAGE_LENGTH),
    ]

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=max_workers), options=options)
    prediction_pb2_grpc.add_PredictionServiceServicer_to_server(PredictionServicer(), server)
    server.add_insecure_port(f"0.0.0.0:{port}")
    return server
