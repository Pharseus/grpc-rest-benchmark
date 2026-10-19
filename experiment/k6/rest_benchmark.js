import http from 'k6/http';
import encoding from 'k6/encoding';
import { check } from 'k6';
import { Trend } from 'k6/metrics';
import { FormData } from './formdata.js';

// Parameterization via Environment Variables
const payloadPath = __ENV.PAYLOAD_PATH || './payloads/small_payload.json';
const targetUrl = __ENV.TARGET_URL || 'http://localhost:8000/predict';

// 1. Load precomputed payload once at init context
const rawPayload = JSON.parse(open(payloadPath));
const preparedFiles = rawPayload.map(item => ({
  data: encoding.b64decode(item.content_b64),
  filename: item.filename,
  content_type: 'image/jpeg'
}));

// Pre-build the FormData body once at init context so we don't rebuild multipart arrays on every request
const fd = new FormData();
for (let i = 0; i < preparedFiles.length; i++) {
  fd.append('images', http.file(preparedFiles[i].data, preparedFiles[i].filename, preparedFiles[i].content_type));
}
const requestBody = fd.body();
const requestParams = {
  headers: {
    'Content-Type': 'multipart/form-data; boundary=' + fd.boundary,
  },
  timeout: '180s',
};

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
  const res = http.post(targetUrl, requestBody, requestParams);

  const isOk = check(res, {
    'status is 200': (r) => r.status === 200,
  });

  if (!isOk) {
    console.error(`[REST Error] Status: ${res.status} | Body: ${res.body ? res.body.substring(0, 300) : 'empty'}`);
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
