import http from 'k6/http';
import encoding from 'k6/encoding';
import { check } from 'k6';
import { Trend } from 'k6/metrics';
import { SharedArray } from 'k6/data';
import { FormData } from './formdata.js';

// Parameterization via Environment Variables
const payloadPath = __ENV.PAYLOAD_PATH || './payloads/small_payload.json';
const targetUrl = __ENV.TARGET_URL || 'http://localhost:8000/predict';

// SharedArray loads the JSON file ONCE in memory, shared across all VUs without duplication
const payloadItems = new SharedArray('images_payload', function () {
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
    http_req_failed: ['rate<0.05'],
  },
};

export default function () {
  const fd = new FormData();
  for (let i = 0; i < payloadItems.length; i++) {
    const item = payloadItems[i];
    fd.append('images', http.file(encoding.b64decode(item.content_b64), item.filename, 'image/jpeg'));
  }

  const res = http.post(targetUrl, fd.body(), {
    headers: {
      'Content-Type': 'multipart/form-data; boundary=' + fd.boundary,
    },
    timeout: '180s',
  });

  const isOk = check(res, {
    'status is 200': (r) => r.status === 200,
  });

  if (!isOk) {
    console.error(`[REST Error] Status: ${res.status} | Body: ${res.body ? res.body.substring(0, 150) : 'empty'}`);
  }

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
