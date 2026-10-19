import http from 'k6/http';
import encoding from 'k6/encoding';
import { check } from 'k6';
import { Trend } from 'k6/metrics';

// Parameterization via Environment Variables
const payloadPath = __ENV.PAYLOAD_PATH || './payloads/small_payload.json';
const targetUrl = __ENV.TARGET_URL || 'http://localhost:8000/predict';

// 1. Load precomputed payload once at init context
const rawPayload = JSON.parse(open(payloadPath));
const files = rawPayload.map(item => http.file(encoding.b64decode(item.content_b64), item.filename, 'image/jpeg'));

// 2. Custom Diagnostic Metrics
const serverPrepTime = new Trend('server_preprocessing_ms');
const serverInfTime = new Trend('server_inference_ms');

export const options = {
  vus: parseInt(__ENV.VUS || '10'),
  iterations: parseInt(__ENV.ITERATIONS || '10'),
  thresholds: {
    http_req_failed: ['rate<0.05'],
  },
};

export default function () {
  const res = http.post(targetUrl, { images: files }, { timeout: '180s' });

  const isOk = check(res, {
    'status is 200': (r) => r.status === 200,
  });

  if (isOk && res.body) {
    try {
      const data = JSON.parse(res.body);
      if (data.timing) {
        serverPrepTime.add(data.timing.preprocessing_ms || 0);
        serverInfTime.add(data.timing.inference_ms || 0);
      }
    } catch (e) {
      // Ignored if JSON parsing fails
    }
  }
}
