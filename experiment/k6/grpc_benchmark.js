import grpc from 'k6/net/grpc';
import { check } from 'k6';
import { Trend } from 'k6/metrics';

const client = new grpc.Client();
// Support proto search paths
client.load(['../../proto', 'proto', '../proto'], 'prediction.proto');

const payloadPath = __ENV.PAYLOAD_PATH || './payloads/small_payload.json';
const targetAddr = __ENV.TARGET_ADDR || 'localhost:50050';

// In k6, binary 'bytes' in protoreflect are passed as base64 string
const rawPayload = JSON.parse(open(payloadPath));
const requestBody = {
  images: rawPayload.map(item => ({
    filename: item.filename,
    content: item.content_b64,
  })),
};

// Custom Diagnostic Metrics
const serverPrepTime = new Trend('server_preprocessing_ms');
const serverInfTime = new Trend('server_inference_ms');

export const options = {
  vus: parseInt(__ENV.VUS || '10'),
  iterations: parseInt(__ENV.ITERATIONS || '10'),
  thresholds: {
    grpc_req_duration: ['p(95)<120000'],
  },
};

export default function () {
  client.connect(targetAddr, { plaintext: true, timeout: '180s' });

  const response = client.invoke('prediction.PredictionService/Predict', requestBody);

  const isOk = check(response, {
    'status is OK': (r) => r && r.status === grpc.StatusOK,
  });

  if (isOk && response.message && response.message.timing) {
    const t = response.message.timing;
    serverPrepTime.add(t.preprocessing_ms || t.preprocessingMs || 0);
    serverInfTime.add(t.inference_ms || t.inferenceMs || 0);
  }

  client.close();
}
