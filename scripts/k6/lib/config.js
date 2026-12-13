// 실행할 때 -e TARGET=lock 또는 -e TARGET=lua로 재고 선점 방식을 고른다.
// 같은 시나리오 파일에서 경로만 바꿔 실행해야 두 방식을 같은 조건으로 비교할 수 있다.
const ORDER_PATHS = {
  lock: '/api/v1/orders',
  lua: '/api/v1/orders/lua',
};

export const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';

export const TARGET = __ENV.TARGET;

if (!ORDER_PATHS[TARGET]) {
  // 오타로 엉뚱한 경로를 측정하지 않도록 시작 전에 멈춘다.
  throw new Error(`TARGET은 ${Object.keys(ORDER_PATHS).join(' 또는 ')}여야 합니다. (입력값: ${TARGET})`);
}

export const ORDER_PATH = ORDER_PATHS[TARGET];
