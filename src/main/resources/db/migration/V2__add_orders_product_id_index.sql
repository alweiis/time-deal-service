-- 재고 현황 API가 상품별 주문 수를 센다. 인덱스가 없으면 셀 때마다 주문 전체를 읽는다
CREATE INDEX idx_orders_product_id ON orders (product_id);
