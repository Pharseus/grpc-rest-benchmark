import time
import logging
import grpc
from concurrent import futures

from proto import prediction_pb2, prediction_pb2_grpc
from app.inference import inference_service, model_manager, inference_scheduler, QueueFullError
from app.config import settings

logger = logging.getLogger("ai_service.grpc")

class PredictionServicer(prediction_pb2_grpc.PredictionServiceServicer):
    """
    gRPC Adapter implementing PredictionService.
    Converts incoming Protobuf PredictionRequest into internal format
    and submits to the identical SharedInferenceScheduler.
    """

    def Predict(self, request: prediction_pb2.PredictionRequest, context: grpc.ServicerContext) -> prediction_pb2.PredictionResponse:
        """
        gRPC Predict RPC handler.

        Timing Boundary Note:
        - grpcio C-core receives HTTP/2 frames and deserializes the Protobuf
          PredictionRequest BEFORE this method is invoked.
        - `adapter_input_materialization_ms` measures unpacking already-deserialized
          `request.images` into Python tuples, NOT Protobuf wire deserialization.
        - `handler_processing_ms` stops BEFORE DiagnosticTiming/PredictionResponse
          construction, Protobuf wire serialization, and HTTP/2 socket transmission,
          and is NOT boundary-equivalent to REST `handler_processing_ms`.
        """
        t_handler_start = time.perf_counter()

        if not model_manager.is_ready():
            context.abort(grpc.StatusCode.UNAVAILABLE, "AI model is warming up or not ready")

        if not request.images:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "No images provided in PredictionRequest")

        # Adapter input materialization: unpack already-deserialized Protobuf image payloads into internal tuples
        t_mat_start = time.perf_counter()
        items = [(img.filename, img.content) for img in request.images]
        mat_duration_ms = round((time.perf_counter() - t_mat_start) * 1000, 2)

        # Submit task to shared FIFO scheduler
        try:
            future = inference_scheduler.submit(items)
        except QueueFullError:
            context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, "Shared inference queue is full")
            return prediction_pb2.PredictionResponse()

        try:
            result = future.result()
        except Exception as e:
            logger.error(f"Inference error in gRPC servicer: {e}", exc_info=True)
            context.abort(grpc.StatusCode.INTERNAL, f"Inference execution failed: {str(e)}")
            return prediction_pb2.PredictionResponse()

        predictions = [
            prediction_pb2.Prediction(
                index=p["index"],
                class_id=p["class_id"],
                label=p["label"]
            )
            for p in result["predictions"]
        ]

        # Handler processing measured before DiagnosticTiming/PredictionResponse construction
        # (excludes Protobuf deserialization before entry and gRPC C-core wire serialization/I/O after return)
        handler_proc_ms = round((time.perf_counter() - t_handler_start) * 1000, 2)

        timing = prediction_pb2.DiagnosticTiming(
            preprocessing_ms=result["timing"]["preprocessing_ms"],
            inference_ms=result["timing"]["inference_ms"],
            total_ms=result["timing"]["total_ms"],
            adapter_input_materialization_ms=mat_duration_ms,
            queue_wait_ms=result["timing"]["queue_wait_ms"],
            handler_processing_ms=handler_proc_ms
        )

        return prediction_pb2.PredictionResponse(
            predictions=predictions,
            images_received=result["images_received"],
            bytes_received=result["bytes_received"],
            timing=timing
        )

def create_grpc_server(port: int = None, max_workers: int = None) -> grpc.Server:
    if port is None:
        port = settings.AI_GRPC_PORT
    if max_workers is None:
        max_workers = settings.AI_GRPC_MAX_WORKERS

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
