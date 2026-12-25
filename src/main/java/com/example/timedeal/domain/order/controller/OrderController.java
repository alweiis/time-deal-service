package com.example.timedeal.domain.order.controller;

import com.example.timedeal.common.response.ApiResponse;
import com.example.timedeal.domain.order.dto.OrderCreateRequest;
import com.example.timedeal.domain.order.dto.OrderCreateResponse;
import com.example.timedeal.domain.order.dto.OrderStatusResponse;
import com.example.timedeal.domain.order.service.OrderIdempotencyService;
import com.example.timedeal.domain.order.service.OrderStatusService;
import com.example.timedeal.domain.product.service.RedissonLockFacade;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/orders")
@RequiredArgsConstructor
public class OrderController {

    private static final String IDEMPOTENCY_KEY_HEADER = "Idempotency-Key";

    private final RedissonLockFacade redissonLockFacade;
    private final OrderStatusService orderStatusService;
    private final OrderIdempotencyService orderIdempotencyService;

    /**
     * 분산 락을 잡고 재고를 차감하는 주문 API
     */
    @PostMapping("/{productId}")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public ApiResponse<OrderCreateResponse> createOrder(
            @PathVariable Long productId,
            @RequestHeader(value = IDEMPOTENCY_KEY_HEADER, required = false) String idempotencyKey,
            @Valid @RequestBody OrderCreateRequest request
            ) {
        String orderNumber = orderIdempotencyService.executeOnce(request.userId(), idempotencyKey,
                () -> redissonLockFacade.decreaseStockAndCreateOrder(productId, request.userId(), request.quantity()));
        return ApiResponse.accepted(new OrderCreateResponse(orderNumber));
    }

    /**
     * 재고 확인과 차감을 Lua 스크립트로 처리하는 주문 API
     */
    @PostMapping("/lua/{productId}")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public ApiResponse<OrderCreateResponse> createOrderWithLua(
            @PathVariable Long productId,
            @RequestHeader(value = IDEMPOTENCY_KEY_HEADER, required = false) String idempotencyKey,
            @Valid @RequestBody OrderCreateRequest request
    ) {
        String orderNumber = orderIdempotencyService.executeOnce(request.userId(), idempotencyKey,
                () -> redissonLockFacade.decreaseStockWithLua(productId, request.userId(), request.quantity()));
        return ApiResponse.accepted(new OrderCreateResponse(orderNumber));
    }

    @GetMapping("/{orderNumber}")
    public ApiResponse<OrderStatusResponse> getOrderStatus(
            @PathVariable String orderNumber
    ) {
        return ApiResponse.success(orderStatusService.getOrderStatus(orderNumber));
    }
}
