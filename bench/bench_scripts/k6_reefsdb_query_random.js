import http from 'k6/http';
import { series, randomRange, recordResponse, options } from './query.js';

export { options };

const url = __ENV.TARGET_URL + '/query';
const params = {
  headers: {
    'Content-Type': 'application/json',
    encoding_format: 'application/csv',
    chunked: 'true',
    chunk_size: '50000',
  },
  timeout: __ENV.REQUEST_TIMEOUT || '60s',
};

export default function () {
  const { value, from, stop } = randomRange();
  // Preserve int64 precision and convert the exclusive stop to an inclusive end.
  const body = `{
    "measurement": "${series.measurement}",
    "condition": {"lhs": "${series.tag}", "rhs": "${value}", "op": "="},
    "field": "${series.field}", "typ": "${series.type}",
    "start_time": ${from}, "end_time": ${stop - 1n},
    "ordered": true, "ascending": true
  }`;
  recordResponse(http.post(url, body, params));
}
