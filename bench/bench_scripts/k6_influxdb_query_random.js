import http from 'k6/http';
import { series, randomRange, recordResponse, options } from './query.js';

export { options };

const url = __ENV.TARGET_URL + '/api/v2/query?org=' + encodeURIComponent(__ENV.INFLUX_ORG);
const params = {
  headers: {
    Accept: 'application/csv',
    'Content-Type': 'application/vnd.flux',
    Authorization: 'Token ' + __ENV.INFLUX_TOKEN,
  },
  timeout: __ENV.REQUEST_TIMEOUT || '60s',
};

export default function () {
  const { value, from, stop } = randomRange();
  const flux = `
from(bucket: ${JSON.stringify(__ENV.INFLUX_BUCKET)})
  |> range(start: time(v: ${from}), stop: time(v: ${stop}))
  |> filter(fn: (r) => r._measurement == "${series.measurement}" and r.${series.tag} == "${value}")
  |> filter(fn: (r) => r._field == "${series.field}")
  |> sort(columns: ["_time"])
`;
  recordResponse(http.post(url, flux, params));
}
