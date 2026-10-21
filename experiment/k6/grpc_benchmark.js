import grpc from 'k6/net/grpc';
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

// Custom Diagnostic Metrics
const serverPrepTime = new Trend('server_preprocessing_ms');
const serverInfTime = new Trend('server_inference_ms');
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

export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],
  scenarios: {
    benchmark: {
      executor: 'shared-iterations',
      vus: parseInt(__ENV.VUS || '10', 10),
      iterations: parseInt(__ENV.ITERATIONS || '10', 10),
      maxDuration: '10m',
    },
  },
  thresholds: {
    grpc_req_duration: ['p(95)<180000'],
  },
};

export default function () {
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
  const response = client.invoke('prediction.PredictionService/Predict', reqBody, {
    timeout: '180s',
  });

  const isOk = check(response, {
    'status is OK': (r) => r && r.status === grpc.StatusOK,
    'all images received': (r) =>
      r &&
      r.message &&
      Number(r.message.imagesReceived || r.message.images_received || 0) === payloadItems.length,
  });

  if (!isOk) {
    console.error(
      `[gRPC Error] Status: ${response ? response.status : 'null'} | Error: ${
        response && response.error ? JSON.stringify(response.error) : 'unknown'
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
    serverPrepTime.add(Number(t.preprocessingMs || t.preprocessing_ms || 0));
    serverInfTime.add(Number(t.inferenceMs || t.inference_ms || 0));
    serverTotalTime.add(Number(t.totalMs || t.total_ms || 0));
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
