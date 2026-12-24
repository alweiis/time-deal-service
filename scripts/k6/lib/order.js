import http from 'k6/http';
import { Counter } from 'k6/metrics';
import { BASE_URL, ORDER_PATH } from './config.js';

// 품절(400)은 정상 응답이다. 진짜 오류만 http_req_failed에 잡히게 한다.
http.setResponseCallback(http.expectedStatuses(200, 202, 400));

export const orderAccepted = new Counter('order_accepted');
export const orderSoldOut = new Counter('order_sold_out');
export const orderError = new Counter('order_error');

const JSON_HEADERS = { 'Content-Type': 'application/json' };

export function prepareProduct(productId, stockQuantity) {
  const res = http.post(
    `${BASE_URL}/api/v1/admin/products/prepare?productId=${productId}&stockQuantity=${stockQuantity}`,
    null,
    { tags: { name: 'PrepareProduct' } },
  );
  if (res.status !== 200) {
    throw new Error(`상품 준비 실패: ${res.status} ${res.body}`);
  }
}

export function getStockStatus(productId) {
  const res = http.get(`${BASE_URL}/api/v1/admin/products/${productId}/stock-status`, {
    tags: { name: 'StockStatus' },
  });
  if (res.status !== 200) {
    throw new Error(`재고 현황 조회 실패: ${res.status} ${res.body}`);
  }
  return res.json('data');
}

// Tomcat이 직접 만든 400처럼 본문이 JSON이 아닌 응답도 있으므로, JSON일 때만 에러 코드를 읽는다.
function errorCode(res) {
  const contentType = res.headers['Content-Type'] || '';
  return contentType.includes('application/json') ? res.json('code') : null;
}

// 주문 1건을 보내고 결과를 접수, 품절, 오류로 나눠 센다.
export function placeOrder(productId, userId) {
  const res = http.post(
    `${BASE_URL}${ORDER_PATH}/${productId}`,
    JSON.stringify({ userId, quantity: 1 }),
    { headers: JSON_HEADERS, tags: { name: 'PlaceOrder' } },
  );

  if (res.status === 202) {
    orderAccepted.add(1);
  } else if (res.status === 400 && errorCode(res) === 'STOCK_001') {
    orderSoldOut.add(1);
  } else {
    orderError.add(1, { status: String(res.status) });
  }
  return res;
}
