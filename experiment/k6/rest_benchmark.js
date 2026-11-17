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

const expectedBytes = payloadItems.reduce(
  (acc, item) => acc + Number(item.size_bytes || 0),
  0
);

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

// Custom Diagnostic Metrics (Component & Aggregate Timings in ms)
const serverPrepTime = new Trend('server_preprocessing_ms');
const serverInfTime = new Trend('server_inference_ms');
const serverMatTime = new Trend('server_adapter_materialization_ms');
// DEPRECATED backward-compatible alias for server_adapter_materialization_ms (does NOT measure multipart wire parsing)
const serverDeserTime = new Trend('server_deserialization_ms');
const serverQueueTime = new Trend('server_queue_wait_ms');
const serverHandlerTime = new Trend('server_handler_processing_ms');
const serverTotalTime = new Trend('server_total_ms');
const successfulRequests = new Counter('successful_requests');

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
    http_req_failed: ['rate<0.05'],
    checks: ['rate==1.0'],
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
    'all images received': () =>
      parsed !== null &&
      parsed.images_received === payloadItems.length &&
      (expectedBytes === 0 || Number(parsed.bytes_received) === expectedBytes),
  });

  if (!isOk) {
    console.error(
      `[REST Error] Status: ${res.status} | Body: ${res.body ? String(res.body).substring(0, 150) : 'empty'}`
    );
    return;
  }

  successfulRequests.add(1);
  if (parsed && parsed.timing) {
    const t = parsed.timing;
    if (t.preprocessing_ms !== undefined && t.preprocessing_ms !== null) {
      serverPrepTime.add(Number(t.preprocessing_ms));
    }
    if (t.inference_ms !== undefined && t.inference_ms !== null) {
      serverInfTime.add(Number(t.inference_ms));
    }

    const matVal =
      t.adapter_input_materialization_ms !== undefined
        ? t.adapter_input_materialization_ms
        : t.deserialization_ms;
    if (matVal !== undefined && matVal !== null) {
      serverMatTime.add(Number(matVal));
      serverDeserTime.add(Number(matVal));
    }

    if (t.queue_wait_ms !== undefined && t.queue_wait_ms !== null) {
      serverQueueTime.add(Number(t.queue_wait_ms));
    }

    const handlerVal =
      t.handler_processing_ms !== undefined ? t.handler_processing_ms : t.server_processing_ms;
    if (handlerVal !== undefined && handlerVal !== null) {
      serverHandlerTime.add(Number(handlerVal));
    }

    if (t.total_ms !== undefined && t.total_ms !== null) {
      serverTotalTime.add(Number(t.total_ms));
    }
  }
}
