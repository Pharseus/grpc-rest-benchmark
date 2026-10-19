import grpc from 'k6/net/grpc';
import encoding from 'k6/encoding';
import { check } from 'k6';
import { Trend } from 'k6/metrics';
import { SharedArray } from 'k6/data';

const client = new grpc.Client();
// Support proto search paths
client.load(['../../proto', 'proto', '../proto'], 'prediction.proto');

const payloadPath = __ENV.PAYLOAD_PATH || './payloads/small_payload.json';
const targetAddr = __ENV.TARGET_ADDR || 'localhost:50050';

// SharedArray loads the JSON file ONCE in memory, shared across all VUs without duplication
const payloadItems = new SharedArray('grpc_payload', function () {
  return JSON.parse(open(payloadPath));
});

// Custom Diagnostic Metrics
const serverPrepTime = new Trend('server_preprocessing_ms');
const serverInfTime = new Trend('server_inference_ms');

export const options = {
  scenarios: {
    benchmark: {
      executor: 'shared-iterations',
      vus: parseInt(__ENV.VUS || '10'),
      iterations: parseInt(__ENV.ITERATIONS || '10'),
      maxDuration: '10m',
    },
  },
  thresholds: {
    grpc_req_duration: ['p(95)<120000'],
  },
};

export default function () {
  client.connect(targetAddr, { plaintext: true, timeout: '180s' });

  const requestBody = {
    images: payloadItems.map(item => ({
      filename: item.filename,
      content: new Uint8Array(encoding.b64decode(item.content_b64)),
    })),
  };

  const response = client.invoke('prediction.PredictionService/Predict', requestBody);

  const isOk = check(response, {
    'status is OK': (r) => r && r.status === grpc.StatusOK,
  });

  if (!isOk) {
    console.error(`[gRPC Error] Status: ${response ? response.status : 'null'} | Error: ${response ? response.error : 'unknown'}`);
  }

  if (isOk && response.message && response.message.timing) {
    const t = response.message.timing;
    serverPrepTime.add(t.preprocessing_ms || t.preprocessingMs || 0);
    serverInfTime.add(t.inference_ms || t.inferenceMs || 0);
  }

  client.close();
}
