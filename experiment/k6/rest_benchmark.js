import http from 'k6/http';
import encoding from 'k6/encoding';
import { check } from 'k6';
import { Trend, Counter } from 'k6/metrics';
import { SharedArray } from 'k6/data';
import { FormData } from './formdata.js';

// Parameterization via Environment Variables
const payloadPath = __ENV.PAYLOAD_PATH || './payloads/small_payload.json';
const multipartBinPath =
  __ENV.MULTIPART_BIN_PATH || payloadPath.replace('_payload.json', '_multipart.bin');
const targetUrl = __ENV.TARGET_URL || 'http://localhost:8000/predict';

const PREBUILT_BOUNDARY = '------k6BenchmarkMultipartBoundary';

// SharedArray loads the JSON metadata ONCE in memory across all VUs
const payloadItems = new SharedArray('rest_images_payload', function () {
  return JSON.parse(open(payloadPath));
});

// Load prebuilt binary multipart body in init stage if available (zero JS overhead)
let prebuiltMultipartBody = null;
try {
  prebuiltMultipartBody = open(multipartBinPath, 'b');
} catch (e) {
  prebuiltMultipartBody = null;
}

// Fallback per-VU cached multipart payload if prebuilt .bin is not present
let fallbackBody = null;
let fallbackBoundary = null;

function getMultipartPayload() {
  if (prebuiltMultipartBody !== null) {
    return { body: prebuiltMultipartBody, boundary: PREBUILT_BOUNDARY };
  }
  if (fallbackBody === null) {
    const fd = new FormData();
    for (let i = 0; i < payloadItems.length; i++) {
      const item = payloadItems[i];
      fd.append(
        'images',
        http.file(encoding.b64decode(item.content_b64), item.filename, 'image/jpeg')
      );
    }
    fallbackBody = fd.body();
    fallbackBoundary = fd.boundary;
  }
  return { body: fallbackBody, boundary: fallbackBoundary };
}

// Custom Diagnostic Metrics
const serverPrepTime = new Trend('server_preprocessing_ms');
const serverInfTime = new Trend('server_inference_ms');
const serverDeserTime = new Trend('server_deserialization_ms');
const serverTotalTime = new Trend('server_total_ms');
const successfulRequests = new Counter('successful_requests');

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
    http_req_failed: ['rate<0.05'],
  },
};

export default function () {
  const mp = getMultipartPayload();

  const res = http.post(targetUrl, mp.body, {
    headers: {
      'Content-Type': 'multipart/form-data; boundary=' + mp.boundary,
    },
    timeout: '180s',
  });

  let parsed = null;
  if (res.status === 200 && res.body) {
    try {
      parsed = JSON.parse(res.body);
    } catch (e) {
      parsed = null;
    }
  }

  const isOk = check(res, {
    'status is 200': (r) => r.status === 200,
    'all images received': () => parsed !== null && parsed.images_received === payloadItems.length,
  });

  if (!isOk) {
    console.error(
      `[REST Error] Status: ${res.status} | Body: ${res.body ? String(res.body).substring(0, 150) : 'empty'}`
    );
    return;
  }

  successfulRequests.add(1);
  if (parsed && parsed.timing) {
    serverPrepTime.add(parsed.timing.preprocessing_ms || 0);
    serverInfTime.add(parsed.timing.inference_ms || 0);
    if (parsed.timing.deserialization_ms !== undefined) {
      serverDeserTime.add(parsed.timing.deserialization_ms || 0);
    }
    serverTotalTime.add(parsed.timing.server_processing_ms || parsed.timing.total_ms || 0);
  }
}

