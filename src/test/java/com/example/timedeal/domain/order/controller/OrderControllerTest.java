package com.example.timedeal.domain.order.controller;

import com.example.timedeal.common.exception.BusinessException;
import com.example.timedeal.common.exception.ErrorCode;
import com.example.timedeal.domain.order.dto.OrderCreateRequest;
import com.example.timedeal.domain.order.dto.OrderStatusResponse;
import com.example.timedeal.domain.order.service.OrderIdempotencyService;
import com.example.timedeal.domain.order.service.OrderStatusService;
import com.example.timedeal.domain.product.service.RedissonLockFacade;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

import java.util.function.Supplier;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(OrderController.class)
class OrderControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockitoBean
    private RedissonLockFacade redissonLockFacade;

    @MockitoBean
    private OrderStatusService orderStatusService;

    @MockitoBean
    private OrderIdempotencyService orderIdempotencyService;

    @Test
    @DisplayName("분산 락 주문을 접수하면 202와 주문 번호를 응답한다")
    void createOrder_returns_accepted_with_order_number() throws Exception {
        // given
        Long productId = 10L;
        Long userId = 1L;
        Long quantity = 2L;
        String orderNumber = "test-order-number";
        String idempotencyKey = "test-idempotency-key";
        when(orderIdempotencyService.executeOnce(eq(userId), eq(idempotencyKey), any()))
                .thenAnswer(invocation -> invocation.<Supplier<String>>getArgument(2).get());

        OrderCreateRequest request = new OrderCreateRequest(userId, quantity);
        when(redissonLockFacade.decreaseStockAndCreateOrder(productId, userId, quantity)).thenReturn(orderNumber);

        // when
        ResultActions result = mockMvc.perform(post("/api/v1/orders/{productId}", productId)
                .header("Idempotency-Key", idempotencyKey)
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(request)));

        // then
        result.andExpect(status().isAccepted())
                .andExpect(jsonPath("$.code").value("SUCCESS"))
                .andExpect(jsonPath("$.data.orderNumber").value(orderNumber));
    }

    @Test
    @DisplayName("Lua 주문을 접수하면 202와 주문 번호를 응답한다")
    void createOrderWithLua_returns_accepted_with_order_number() throws Exception {
        // given
        Long productId = 10L;
        Long userId = 1L;
        Long quantity = 2L;
        String orderNumber = "test-order-number";
        String idempotencyKey = "test-idempotency-key";
        when(orderIdempotencyService.executeOnce(eq(userId), eq(idempotencyKey), any()))
                .thenAnswer(invocation -> invocation.<Supplier<String>>getArgument(2).get());

        OrderCreateRequest request = new OrderCreateRequest(userId, quantity);
        when(redissonLockFacade.decreaseStockWithLua(productId, userId, quantity)).thenReturn(orderNumber);

        // when
        ResultActions result = mockMvc.perform(post("/api/v1/orders/lua/{productId}", productId)
                .header("Idempotency-Key", idempotencyKey)
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(request)));

        // then
        result.andExpect(status().isAccepted())
                .andExpect(jsonPath("$.code").value("SUCCESS"))
                .andExpect(jsonPath("$.data.orderNumber").value(orderNumber));
    }

    @Test
    @DisplayName("처리 중인 주문을 조회하면 PENDING과 빈 수량·생성 시각을 응답한다")
    void getOrderStatus_returns_pending_with_null_details() throws Exception {
        // given
        String orderNumber = "test-order-number";
        when(orderStatusService.getOrderStatus(orderNumber)).thenReturn(OrderStatusResponse.pending(orderNumber));

        // when
        ResultActions result = mockMvc.perform(get("/api/v1/orders/{orderNumber}", orderNumber));

        // then
        result.andExpect(status().isOk())
                .andExpect(jsonPath("$.data.orderNumber").value(orderNumber))
                .andExpect(jsonPath("$.data.status").value("PENDING"))
                .andExpect(jsonPath("$.data.quantity").isEmpty())
                .andExpect(jsonPath("$.data.createdAt").isEmpty());
    }

    @Test
    @DisplayName("없는 주문 번호를 조회하면 404와 ORDER_001을 응답한다")
    void getOrderStatus_unknown_order_number_returns_not_found() throws Exception {
        // given
        String unknownOrderNumber = "unknown-order-number";
        when(orderStatusService.getOrderStatus(unknownOrderNumber)).thenThrow(new BusinessException(ErrorCode.ORDER_NOT_FOUND));

        // when
        ResultActions result = mockMvc.perform(get("/api/v1/orders/{orderNumber}", unknownOrderNumber));

        // then
        result.andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("ORDER_001"));
    }

    @Test
    @DisplayName("수량이 0이면 400과 검증 메시지를 응답하고, 주문 로직을 호출하지 않는다")
    void createOrder_quantityZero_returnsBadRequest() throws Exception {
        // given
        Long productId = 10L;
        Long userId = 1L;
        Long quantity = 0L;
        OrderCreateRequest request = new OrderCreateRequest(userId, quantity);

        // when
        ResultActions result = mockMvc.perform(post("/api/v1/orders/{productId}", productId)
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(request)));

        // then
        result.andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("COMMON_001"))
                .andExpect(jsonPath("$.message").value("수량은 1개 이상이어야 합니다."));

        verifyNoInteractions(redissonLockFacade);
    }

}
