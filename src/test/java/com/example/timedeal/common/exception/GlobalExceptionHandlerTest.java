package com.example.timedeal.common.exception;

import com.example.timedeal.domain.order.controller.OrderController;
import com.example.timedeal.domain.order.service.OrderStatusService;
import com.example.timedeal.domain.product.service.RedissonLockFacade;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(OrderController.class)
class GlobalExceptionHandlerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private RedissonLockFacade redissonLockFacade;

    @MockitoBean
    private OrderStatusService orderStatusService;

    @Test
    @DisplayName("요청 본문이 없으면 400과 COMMON_001을 응답한다")
    void missing_body_returns_bad_request() throws Exception {
        ResultActions result = mockMvc.perform(post("/api/v1/orders/{productId}", 10L)
                .contentType(MediaType.APPLICATION_JSON));

        result.andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("COMMON_001"));
    }

    @Test
    @DisplayName("JSON 형식이 잘못되면 400과 COMMON_001을 응답한다")
    void malformed_json_returns_bad_request() throws Exception {
        String malformedJson = "{\"userId\": 1, \"quantity\": ";

        ResultActions result = mockMvc.perform(post("/api/v1/orders/{productId}", 10L)
                .contentType(MediaType.APPLICATION_JSON)
                .content(malformedJson));

        result.andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("COMMON_001"));
    }

    @Test
    @DisplayName("상품 ID가 숫자가 아니면 400과 COMMON_001을 응답한다")
    void path_variable_type_mismatch_returns_bad_request() throws Exception {
        ResultActions result = mockMvc.perform(post("/api/v1/orders/{productId}", "abc")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"userId\": 1, \"quantity\": 1}"));

        result.andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("COMMON_001"));
    }

    @Test
    @DisplayName("없는 주소를 요청하면 404와 COMMON_404를 응답한다")
    void unknown_url_returns_not_found() throws Exception {
        ResultActions result = mockMvc.perform(get("/api/v1/unknown"));

        result.andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("COMMON_404"));
    }

    @Test
    @DisplayName("지원하지 않는 HTTP 메서드로 요청하면 405와 COMMON_405를 응답한다")
    void unsupported_method_returns_method_not_allowed() throws Exception {
        ResultActions result = mockMvc.perform(delete("/api/v1/orders/{productId}", 10L));

        result.andExpect(status().isMethodNotAllowed())
                .andExpect(jsonPath("$.code").value("COMMON_405"));
    }
}
