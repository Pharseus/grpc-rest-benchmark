import grpc from 'k6/net/grpc';
import exec from 'k6/execution';
import { check } from 'k6';
import { Trend, Counter } from 'k6/metrics';
import { SharedArray } from 'k6/data';

const client = new grpc.Client();
// Support running from repository root or from experiment/k6 directory
client.load(['proto', '../../proto', '../proto'], 'prediction.proto');

const payloadPath = __ENV.PAYLOAD_PATH || './payloads/small_payload.json';
const targetAddr = __ENV.TARGET_ADDR || 'localhost:50050';

// SharedArray loads the JSON file ONCE in memory, shared across all VUs
const payloadItems = new SharedArray('grpc_images_payload', function () {
  return JSON.parse(open(payloadPath));
});

const expectedBytes = payloadItems.reduce(
  (acc, item) => acc + Number(item.size_bytes || 0),
  0
);

// Custom Diagnostic Metrics (Component & Aggregate Timings in ms)
const serverPrepTime = new Trend('server_preprocessing_ms');
const serverInfTime = new Trend('server_inference_ms');
const serverMatTime = new Trend('server_adapter_materialization_ms');
// DEPRECATED backward-compatible alias for server_adapter_materialization_ms (does NOT measure Protobuf wire deserialization)
const serverDeserTime = new Trend('server_deserialization_ms');
const serverQueueTime = new Trend('server_queue_wait_ms');
const serverHandlerTime = new Trend('server_handler_processing_ms');
const serverTotalTime = new Trend('server_total_ms');
const successfulRequests = new Counter('successful_requests');

const MAX_MSG_BYTES = 100 * 1024 * 1024; // 100 MB

// Per-VU state: reuse HTTP/2 connection and pre-mapped request structure across iterations
let isConnected = false;
let cachedRequest = null;

function getGrpcRequest() {
  if (cachedRequest === null) {
    // k6/net/grpc uses protojson mapping where Protobuf `bytes` fields are base64 strings
    // and are decoded by k6's Go runtime into binary Protobuf bytes on the HTTP/2 wire.
    const imgs = new Array(payloadItems.length);
    for (let i = 0; i < payloadItems.length; i++) {
      const item = payloadItems[i];
      imgs[i] = {
        filename: item.filename,
        content: item.content_b64,
      };
    }
    cachedRequest = { images: imgs };
  }
  return cachedRequest;
}

const vus = parseInt(__ENV.VUS || '10', 10);
const iterationsPerVu = parseInt(__ENV.ITERATIONS_PER_VU || __ENV.ITERATIONS || '10', 10);

export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],
  scenarios: {
    benchmark: {
      executor: 'per-vu-iterations',
      vus: vus,
      iterations: iterationsPerVu,
      maxDuration: '10m',
    },
  },
  thresholds: {
    grpc_req_duration: ['p(95)<180000'],
    checks: ['rate==1.0'],
  },
};

export default function () {
  let response = null;
  let connectOrInvokeErr = null;

  try {
    if (!isConnected) {
      client.connect(targetAddr, {
        plaintext: true,
        timeout: '60s',
        maxReceiveSize: MAX_MSG_BYTES,
        maxSendSize: MAX_MSG_BYTES,
      });
      isConnected = true;
    }

    const reqBody = getGrpcRequest();
    response = client.invoke('prediction.PredictionService/Predict', reqBody, {
      timeout: '180s',
    });
  } catch (err) {
    connectOrInvokeErr = err;
    isConnected = false;
  }

  const isOk = check(response, {
    'status is OK': (r) => connectOrInvokeErr === null && r !== null && r.status === grpc.StatusOK,
    'all images received': (r) => {
      if (connectOrInvokeErr !== null || !r || !r.message) return false;
      const imgsRecv = Number(r.message.imagesReceived || r.message.images_received || 0);
      const bytesRecv = Number(r.message.bytesReceived || r.message.bytes_received || 0);
      return (
        imgsRecv === payloadItems.length &&
        (expectedBytes === 0 || bytesRecv === expectedBytes)
      );
    },
  });

  try {
    if (!isOk) {
      console.error(
        `[gRPC Error] Status: ${response ? response.status : 'null'} | Error: ${
          connectOrInvokeErr
            ? String(connectOrInvokeErr)
            : response && response.error
            ? JSON.stringify(response.error)
            : 'unknown'
        }`
      );
      isConnected = false;
      try {
        client.close();
      } catch (e) {
        // ignore
      }
      return;
    }

    successfulRequests.add(1);
    if (response.message && response.message.timing) {
      const t = response.message.timing;
      const prepVal = t.preprocessingMs !== undefined ? t.preprocessingMs : t.preprocessing_ms;
      if (prepVal !== undefined && prepVal !== null) serverPrepTime.add(Number(prepVal));

      const infVal = t.inferenceMs !== undefined ? t.inferenceMs : t.inference_ms;
      if (infVal !== undefined && infVal !== null) serverInfTime.add(Number(infVal));

      const matVal =
        t.adapterInputMaterializationMs !== undefined
          ? t.adapterInputMaterializationMs
          : t.adapter_input_materialization_ms;
      if (matVal !== undefined && matVal !== null) {
        serverMatTime.add(Number(matVal));
        serverDeserTime.add(Number(matVal));
      }

      const queueVal = t.queueWaitMs !== undefined ? t.queueWaitMs : t.queue_wait_ms;
      if (queueVal !== undefined && queueVal !== null) serverQueueTime.add(Number(queueVal));

      const handlerVal =
        t.handlerProcessingMs !== undefined ? t.handlerProcessingMs : t.handler_processing_ms;
      if (handlerVal !== undefined && handlerVal !== null) {
        serverHandlerTime.add(Number(handlerVal));
      }

      const totalVal = t.totalMs !== undefined ? t.totalMs : t.total_ms;
      if (totalVal !== undefined && totalVal !== null) {
        serverTotalTime.add(Number(totalVal));
      }
    }
  } finally {
    // Persistent connection per VU: close safely when this VU finishes its workload
    if (exec.vu.iterationInInstance >= iterationsPerVu - 1) {
      if (isConnected) {
        try {
          client.close();
        } catch (e) {
          // ignore
        }
        isConnected = false;
      }
    }
  }
}

export function teardown() {
  if (isConnected) {
    try {
      client.close();
    } catch (e) {
      // ignore
    }
  }
}
