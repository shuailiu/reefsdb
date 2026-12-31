import { check } from 'k6';
import { Counter } from 'k6/metrics';

// Shared by both k6 clients. All bounds and generated timestamps are in ns.
const second = 1000000000n;
const jan1 = 1767225600000000000n;
const datasets = {
  'cpu-only': {
    measurement: 'cpu', field: 'usage_system', type: 'integer',
    tag: 'hostname', prefix: 'host_', first: 0, count: 1000,
    start: jan1, end: jan1 + 86400n * second,
  },
  alibaba: {
    measurement: 'alibaba_machine_usage', field: 'cpu_util_percent', type: 'float',
    tag: 'machine_bucket', prefix: '', first: 0, count: 2000,
    start: jan1, end: jan1 + 8n * 86400n * second,
  },
  google: {
    measurement: 'task_usage', field: 'cpu_rate', type: 'float',
    tag: 'machine_bucket', prefix: '', first: 1, count: 1000,
    // The original ten-part input ends at 50711s. Part 00019 ends at 100823s.
    start: 600n * second, end: (__ENV.GOOGLE_PARTS === '10' ? 50712n : 100824n) * second,
  },
};

export const series = datasets[__ENV.DATA];
if (!series) throw new Error('DATA must be cpu-only, alibaba or google');

const start = BigInt(__ENV.START_NS || series.start);
const end = BigInt(__ENV.END_NS || series.end);
const windowNs = BigInt(__ENV.WINDOW_HOURS || 10) * 3600n * second;
if (windowNs <= 0n || end - start < windowNs) {
  throw new Error('The positive query window must fit within [START_NS, END_NS)');
}
const slots = Number((end - start - windowNs) / second) + 1;

export function randomRange() {
  const from = start + BigInt(Math.floor(Math.random() * slots)) * second;
  const id = series.first + Math.floor(Math.random() * series.count);
  return { value: series.prefix + id, from, stop: from + windowNs };
}

const withData = new Counter('queries_with_data');

export function recordResponse(res) {
  const ok = check(res, { 'status is 200': (r) => r.status === 200 });
  // A query can race ingestion. Both APIs return CSV with a header for hits.
  // An empty response may be HTTP 200 with just a CRLF from Flux.
  const header = ok && res.body ? res.body.indexOf('\n') : -1;
  withData.add(header >= 0 && res.body.length > header + 3 ? 1 : 0);
}

export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'p(99.9)', 'p(99.99)', 'max'],
};
