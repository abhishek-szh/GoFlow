// Load test. PROFILE selects one of the workloads below, default "normal".
// Run it through `make load-test`, which lifts the rate limits first.
import http from 'k6/http';
import exec from 'k6/execution';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const base = __ENV.BASE_URL || 'http://localhost:8080';
const seconds = Number(__ENV.SECONDS || 30);
const phase = (share) => `${Math.max(1, Math.round(seconds * share))}s`;
const arrival = (rate, vus) => ({ executor: 'constant-arrival-rate', rate, timeUnit: '1s', duration: phase(1), preAllocatedVUs: vus, maxVUs: vus });

// orders is the share of requests that place an order; the rest are reads.
const profiles = {
  normal: { orders: 0.2, scenario: arrival(100, 100) },
  sustained: { orders: 0.2, scenario: { ...arrival(200, 200), duration: phase(2) } },
  spike: {
    orders: 0.2,
    scenario: {
      executor: 'ramping-arrival-rate', startRate: 50, timeUnit: '1s', preAllocatedVUs: 400, maxVUs: 400,
      stages: [{ target: 50, duration: phase(0.3) }, { target: 600, duration: phase(0.1) }, { target: 600, duration: phase(0.3) }, { target: 50, duration: phase(0.1) }, { target: 50, duration: phase(0.2) }],
    },
  },
  concurrency: { orders: 0.2, scenario: { executor: 'constant-vus', vus: 200, duration: phase(1) } },
  reads: { orders: 0, scenario: { executor: 'constant-vus', vus: 50, duration: phase(1) } },
  orders: { orders: 1, scenario: { executor: 'constant-vus', vus: 50, duration: phase(1) } },
};
const name = __ENV.PROFILE || 'normal';
const profile = profiles[name];
if (!profile) throw new Error(`unknown PROFILE ${name}; use one of ${Object.keys(profiles)}`);

export const options = {
  scenarios: { [name]: profile.scenario },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
  // A threshold per kind of request makes k6 report them separately.
  thresholds: {
    http_req_failed: ['rate<0.01'],
    'http_req_duration{kind:order}': ['p(95)<2000'],
    'http_req_duration{kind:read}': ['p(95)<1000'],
  },
};
const placed = new Counter('orders_placed');
const json = { 'Content-Type': 'application/json' };

function post(path, body, headers) {
  const r = http.post(base + path, JSON.stringify(body), { headers: { ...json, ...headers }, tags: { kind: 'setup' } });
  if (r.status >= 300) throw new Error(`${path}: ${r.status} ${r.body}`);
  return r.json();
}

export function setup() {
  const login = (email, password) => ({ Authorization: `Bearer ${post('/api/v1/auth/login', { email, password }).accessToken}` });
  const admin = login(__ENV.ADMIN_EMAIL, __ENV.ADMIN_PASSWORD);
  const run = `${Date.now()}`;
  const products = [];
  for (let i = 0; i < 50; i++) {
    products.push(post('/api/v1/inventory/products', { name: `Load ${i}`, sku: `load-${run}-${i}`, price: 1000, currency: 'EUR', initialQuantity: 1000000 }, admin).productId);
  }
  const customers = [];
  for (let i = 0; i < 10; i++) {
    const email = `load-${run}-${i}@example.com`;
    post('/api/v1/auth/register', { email, name: 'Load', password: 'load-test-password' });
    customers.push(login(email, 'load-test-password'));
  }
  return { products, customers, run };
}

const pick = (list) => list[Math.floor(Math.random() * list.length)];

export default function (data) {
  const headers = pick(data.customers);
  if (Math.random() < profile.orders) {
    const key = `${data.run}-${exec.scenario.iterationInTest}`;
    const r = http.post(`${base}/api/v1/orders`, JSON.stringify({ items: [{ productId: pick(data.products), quantity: 1 }] }),
      { headers: { ...headers, ...json, 'Idempotency-Key': key }, tags: { kind: 'order' } });
    if (check(r, { 'order accepted': (r) => r.status === 201 })) placed.add(1);
    return;
  }
  const dice = Math.random();
  const url = dice < 0.6 ? `/api/v1/inventory/products/${pick(data.products)}` : dice < 0.8 ? `/api/v1/inventory/${pick(data.products)}` : dice < 0.9 ? '/api/v1/inventory/products?limit=20' : '/api/v1/orders?limit=20';
  check(http.get(base + url, { headers, tags: { kind: 'read' } }), { 'read ok': (r) => r.status === 200 });
}
