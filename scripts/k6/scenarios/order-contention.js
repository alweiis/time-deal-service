import { check, sleep } from 'k6';
import exec from 'k6/execution';
import { TARGET } from '../lib/config.js';
import { getStockStatus, placeOrder, prepareProduct } from '../lib/order.js';

// 재고보다 훨씬 많은 주문이 동시에 몰릴 때 초과 판매가 없는지 확인한다.
// 성능이 아니라 정합성을 판정하는 시나리오다.
const PRODUCT_ID = 1;
const STOCK = 100;
const ORDERS = 1000;
const CONSUMER_WAIT_SECONDS = 30;

export const options = {
  scenarios: {
    contention: {
      executor: 'shared-iterations',
      vus: 200,
      iterations: ORDERS,
      maxDuration: '1m',
    },
  },
  thresholds: {
    order_accepted: [`count==${STOCK}`],
    order_sold_out: [`count==${ORDERS - STOCK}`],
    order_error: ['count==0'],
    // 준비·조회 요청을 빼고 주문 요청의 응답 시간만 요약에 따로 보여 주려고 둔다.
    'http_req_duration{name:PlaceOrder}': ['p(95)>=0'],
    // teardown의 정합성 check가 모두 통과해야 한다.
    'checks{group:::teardown}': ['rate==1'],
  },
  tags: { target: TARGET },
};

export function setup() {
  prepareProduct(PRODUCT_ID, STOCK);
  const before = getStockStatus(PRODUCT_ID);
  return { initialOrderCount: before.orderCount };
}

export default function () {
  placeOrder(PRODUCT_ID, exec.scenario.iterationInTest + 1);
}

// 주문 저장은 Kafka Consumer가 비동기로 하므로, DB 반영이 끝날 때까지 기다린 뒤 확인한다.
export function teardown(data) {
  let status;
  for (let i = 0; i < CONSUMER_WAIT_SECONDS; i++) {
    status = getStockStatus(PRODUCT_ID);
    if (status.dbStock === status.redisStock) {
      break;
    }
    sleep(1);
  }

  const newOrders = status.orderCount - data.initialOrderCount;
  console.log(`재고 현황: Redis ${status.redisStock}, DB ${status.dbStock}, 새 주문 ${newOrders}건`);

  check(status, {
    'Redis 재고가 0이다': (s) => s.redisStock === 0,
    'DB 재고가 Redis 재고와 같다': (s) => s.dbStock === s.redisStock,
    '새 주문 수가 초기 재고와 같다': () => newOrders === STOCK,
  });
}
