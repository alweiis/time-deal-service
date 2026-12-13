import exec from 'k6/execution';
import { TARGET } from '../lib/config.js';
import { placeOrder, prepareProduct } from '../lib/order.js';

// 품절이 나지 않는 조건에서 주문 접수 경로의 처리량과 응답 시간을 잰다.
// 초당 요청 수를 고정해야(open model) 두 경로의 응답 시간을 같은 부하에서 비교할 수 있다.
const PRODUCT_ID = 1;
const STOCK = 1_000_000;
const RATE = Number(__ENV.RATE || 200);

export const options = {
  scenarios: {
    // JIT 컴파일과 커넥션 풀이 준비되도록 먼저 돌린다. 결과 판정에서는 뺀다.
    warmup: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: '20s',
      preAllocatedVUs: 50,
      maxVUs: 500,
    },
    measure: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: '60s',
      startTime: '25s',
      preAllocatedVUs: 50,
      maxVUs: 500,
    },
  },
  thresholds: {
    // 측정 구간만 판정한다. 기준선 측정이라 오류와 누락만 실패로 본다.
    'http_req_failed{scenario:measure}': ['rate==0'],
    'dropped_iterations{scenario:measure}': ['count==0'],
    // 응답 시간 상한은 아직 정하지 않았다. 측정 구간의 응답 시간을 요약에 따로 보여 주려고 둔다.
    'http_req_duration{scenario:measure}': ['p(95)>=0'],
    'order_sold_out{scenario:measure}': ['count==0'],
  },
  summaryTrendStats: ['avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  tags: { target: TARGET },
};

export function setup() {
  prepareProduct(PRODUCT_ID, STOCK);
}

export default function () {
  placeOrder(PRODUCT_ID, exec.scenario.iterationInTest + 1);
}
