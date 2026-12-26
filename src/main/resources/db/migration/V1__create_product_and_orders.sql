CREATE TABLE product
(
    id             BIGINT NOT NULL AUTO_INCREMENT,
    name           VARCHAR(255),
    price          BIGINT,
    stock_quantity BIGINT,
    version        BIGINT,
    PRIMARY KEY (id)
);

CREATE TABLE orders
(
    id           BIGINT                                  NOT NULL AUTO_INCREMENT,
    order_number VARCHAR(36)                             NOT NULL,
    user_id      BIGINT,
    product_id   BIGINT,
    quantity     BIGINT,
    status       ENUM ('COMPLETED', 'FAILED', 'PENDING') NOT NULL,
    created_at   DATETIME(6),
    PRIMARY KEY (id),
    -- 같은 주문 이벤트가 동시에 처리돼도 한 번만 저장되게 한다
    CONSTRAINT uk_orders_order_number UNIQUE (order_number)
);
