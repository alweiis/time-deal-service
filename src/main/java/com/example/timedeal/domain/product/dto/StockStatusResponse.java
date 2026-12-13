package com.example.timedeal.domain.product.dto;

/**
 * 부하 테스트 전후에 재고 정합성을 확인하기 위한 상품별 재고 현황.
 * Redis 재고는 주문 접수 시점에, DB 재고와 주문 수는 Kafka Consumer 처리 후에 반영된다.
 * redisStock이 null이면 Redis에 재고 키가 없다는 뜻이다.
 */
public record StockStatusResponse(
        Long productId,
        Long dbStock,
        Long redisStock,
        long orderCount
) {
}
