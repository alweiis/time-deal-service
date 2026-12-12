package com.example.timedeal.domain.order.controller;

import com.example.timedeal.domain.order.dto.OrderCreateRequest;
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

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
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

    @Test
    @DisplayName("정상 요청이면 200을 응답하고, 요청 값 그대로 분산 락 주문을 호출한다")
    void createOrder_success() throws Exception {
        // given
        Long productId = 10L;
        Long userId = 1L;
        Long quantity = 2L;
        OrderCreateRequest request = new OrderCreateRequest(userId, quantity);

        // when
        ResultActions result = mockMvc.perform(post("/api/v1/orders/{productId}", productId)
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(request)));

        // then
        result.andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("SUCCESS"))
                .andExpect(jsonPath("$.data").value("주문 요청이 성공적으로 접수되었습니다. (분산 락)"));

        verify(redissonLockFacade).decreaseStockAndCreateOrder(productId, userId, quantity);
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