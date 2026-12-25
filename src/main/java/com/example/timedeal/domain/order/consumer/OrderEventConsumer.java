package com.example.timedeal.domain.order.consumer;

import com.example.timedeal.domain.order.entity.Order;
import com.example.timedeal.domain.order.event.OrderEvent;
import com.example.timedeal.domain.order.repository.OrderRepository;
import com.example.timedeal.domain.product.service.ProductService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;

/**
 * 접수된 주문 이벤트를 받아 DB 재고를 차감하고 주문 결과를 저장한다
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventConsumer {

    private final ProductService productService;
    private final OrderRepository orderRepository;

    /**
     * 재고 차감과 주문 저장을 한 트랜잭션으로 처리한다. 실패하면 2초 간격으로 재시도하고, 모두 실패하면 DLT로 보낸다
     */
    @RetryableTopic(backoff = @Backoff(delay = 2000))
    @Transactional
    @KafkaListener(topics = "order-create-topic", groupId = "time-deal-group")
    public void consumeOrderEvent(
            OrderEvent orderEvent,
            @Header(value = "traceId", required = false) String traceId
    ) {
        // 주문을 접수한 요청과 같은 traceId로 로그를 남겨, 접수부터 처리까지 이어서 볼 수 있게 한다
        String currentTraceId = (traceId != null) ? traceId : "unknown";
        MDC.put("traceId", currentTraceId);

        try {
            log.info("카프카에서 주문 이벤트 수신 완료! Data: {}, TraceID: {}", orderEvent, traceId);

            // 재시도와 DLT 이동을 확인할 수 있게, 상품 ID 999는 항상 실패시킨다
            if (orderEvent.productId().equals(999L)) {
                throw new RuntimeException("DB 장애 발생 시뮬레이션!");
            }

            // 주문 저장과 같은 DB에서 확인해야 롤백된 이벤트를 처리된 것으로 착각하지 않는다
            // 동시에 들어온 중복은 order_number의 unique 제약이 막는다
            if (orderRepository.existsByOrderNumber(orderEvent.orderNumber())) {
                log.warn("이미 처리된 주문 이벤트라 건너뜀, 주문번호: {}", orderEvent.orderNumber());
                return;
            }

            processOrder(orderEvent);

            log.info("주문 처리 완료 (상품 ID: {}, 유저 ID: {})", orderEvent.productId(), orderEvent.userId());
        } catch (Exception e) {
            log.error("주문 처리 중 에러 발생: {}", e.getMessage());
            // 예외를 삼키면 처리에 성공한 것으로 보고 재시도하지 않는다
            throw e;
        } finally {
            MDC.clear();
        }
    }

    private void processOrder(OrderEvent orderEvent) {
        productService.decreaseStock(orderEvent.productId(), orderEvent.quantity());
        Order order = Order.completed(orderEvent.orderNumber(), orderEvent.userId(), orderEvent.productId(), orderEvent.quantity());
        orderRepository.save(order);
    }

    /**
     * 재시도를 모두 실패한 주문을 FAILED로 저장한다. 이미 결과가 있는 주문은 덮어쓰지 않는다
     */
    @DltHandler
    public void handleDlt(OrderEvent orderEvent, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        log.error("=== [DLQ 발생] 모든 재시도 실패, 메시지 격리 완료 ===");
        log.error("Topic: {}, Data: {}", topic, orderEvent);
        Optional<Order> optionalOrder = orderRepository.findByOrderNumber(orderEvent.orderNumber());
        if (optionalOrder.isPresent()) {
            Order order = optionalOrder.get();
            log.warn("이미 결과가 저장된 주문이라 FAILED로 기록하지 않음, 주문번호: {}, 기존 주문의 상태: {}", order.getOrderNumber(), order.getStatus());
            return;
        }
        Order failedOrder = Order.failed(orderEvent.orderNumber(), orderEvent.userId(), orderEvent.productId(), orderEvent.quantity());
        orderRepository.save(failedOrder);
    }
}
