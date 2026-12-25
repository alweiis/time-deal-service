package com.example.timedeal.common.exception;

import com.example.timedeal.domain.order.controller.OrderController;
import com.example.timedeal.domain.order.service.OrderIdempotencyService;
import com.example.timedeal.domain.order.service.OrderStatusService;
import com.example.timedeal.domain.product.service.RedissonLockFacade;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(OrderController.class)
@ExtendWith(OutputCaptureExtension.class)
class GlobalExceptionHandlerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private RedissonLockFacade redissonLockFacade;

    @MockitoBean
    private OrderStatusService orderStatusService;

    @MockitoBean
    private OrderIdempotencyService orderIdempotencyService;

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

    @Test
    @DisplayName("5xx BusinessException은 ERROR로 남기고 원인 예외까지 기록한다")
    void server_error_logs_error_with_cause(CapturedOutput output) throws Exception {
        InterruptedException cause = new InterruptedException("락 대기 중 인터럽트");
        when(orderStatusService.getOrderStatus("test-order-number"))
                .thenThrow(new BusinessException(ErrorCode.INTERNAL_SERVER_ERROR, cause));

        ResultActions result = mockMvc.perform(get("/api/v1/orders/{orderNumber}", "test-order-number"));

        result.andExpect(status().isInternalServerError());
        assertThat(output.getAll())
                .contains("ERROR")
                .contains("Caused by: java.lang.InterruptedException: 락 대기 중 인터럽트");
    }

    @Test
    @DisplayName("4xx BusinessException은 WARN으로 남기고 스택 트레이스는 기록하지 않는다")
    void client_error_logs_warn_without_stack_trace(CapturedOutput output) throws Exception {
        when(orderStatusService.getOrderStatus("unknown-order-number"))
                .thenThrow(new BusinessException(ErrorCode.ORDER_NOT_FOUND));

        ResultActions result = mockMvc.perform(get("/api/v1/orders/{orderNumber}", "unknown-order-number"));

        result.andExpect(status().isNotFound());
        assertThat(output.getAll())
                .contains("WARN")
                .doesNotContain("ERROR")
                .doesNotContain("\tat ");
    }

    @Test
    @DisplayName("예상하지 못한 예외는 500으로 응답하고 스택 트레이스를 ERROR로 남긴다")
    void unexpected_exception_logs_error_with_stack_trace(CapturedOutput output) throws Exception {
        when(orderStatusService.getOrderStatus("test-order-number"))
                .thenThrow(new IllegalStateException("예상하지 못한 오류"));

        ResultActions result = mockMvc.perform(get("/api/v1/orders/{orderNumber}", "test-order-number"));

        result.andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.code").value("COMMON_500"));
        assertThat(output.getAll())
                .contains("ERROR")
                .contains("java.lang.IllegalStateException: 예상하지 못한 오류")
                .contains("\tat ");
    }
}
