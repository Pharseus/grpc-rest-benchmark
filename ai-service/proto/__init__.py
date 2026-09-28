import sys
from pathlib import Path

_proto_dir = str(Path(__file__).parent.resolve())
if _proto_dir not in sys.path:
    sys.path.insert(0, _proto_dir)

from . import prediction_pb2
from . import prediction_pb2_grpc

__all__ = ["prediction_pb2", "prediction_pb2_grpc"]
