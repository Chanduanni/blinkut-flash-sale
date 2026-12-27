import http from 'k6/http';
import { Counter } from 'k6/metrics';

const BASE = __ENV.BASE || 'http://localhost:8000';
const STOCK = 100;
const reserved = new Counter('reserved_units');
http.setResponseCallback(http.expectedStatuses(200, 409, 429));

export const options = {
  scenarios: { flash: { executor: 'constant-arrival-rate', rate: 200, timeUnit: '1s',
    duration: '30s', preAllocatedVUs: 200, maxVUs: 500 } },
  thresholds: { reserved_units: [`count<=${STOCK}`], http_req_failed: ['rate<0.01'] },
};

const json = { 'Content-Type': 'application/json' };
const item = { store_id: 'load', product_id: 'hot' };

export function setup() {
  const res = http.post(`${BASE}/api/eval/setup`,
    JSON.stringify({ ...item, stock: STOCK, users: 500 }), { headers: json });
  return { users: res.json('users') };
}

export default function (data) {
  const user = data.users[Math.floor(Math.random() * data.users.length)];
  const res = http.post(`${BASE}/api/cart/reserve`, JSON.stringify({ ...item, qty: 1 }),
    { headers: { ...json, Authorization: `Bearer ${user.token}` } });
  if (res.status === 200) reserved.add(1);
}
