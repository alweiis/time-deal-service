package com.example.timedeal.common.exception;

import lombok.Getter;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;

@Getter
@RequiredArgsConstructor
public enum ErrorCode {
    // 공통 에러
    INVALID_INPUT_VALUE(HttpStatus.BAD_REQUEST, "COMMON_001", "잘못된 입력값입니다."),
    RESOURCE_NOT_FOUND(HttpStatus.NOT_FOUND, "COMMON_404", "존재하지 않는 주소입니다."),
    METHOD_NOT_ALLOWED(HttpStatus.METHOD_NOT_ALLOWED, "COMMON_405", "지원하지 않는 HTTP 메서드입니다."),
    INTERNAL_SERVER_ERROR(HttpStatus.INTERNAL_SERVER_ERROR, "COMMON_500", "서버 내부 에러가 발생했습니다."),

    // 비즈니스 에러
    PRODUCT_NOT_FOUND(HttpStatus.NOT_FOUND, "PRODUCT_001", "존재하지 않는 상품입니다."),
    OUT_OF_STOCK(HttpStatus.BAD_REQUEST, "STOCK_001", "재고가 부족합니다."),
    STOCK_CONFLICT(HttpStatus.CONFLICT, "STOCK_002", "요청이 몰려 처리하지 못했습니다. 다시 시도해 주세요."),
    ORDER_NOT_FOUND(HttpStatus.NOT_FOUND, "ORDER_001", "존재하지 않는 주문입니다."),
    ORDER_IN_PROGRESS(HttpStatus.CONFLICT, "ORDER_002", "같은 주문 요청을 처리하고 있습니다. 잠시 후 다시 시도해 주세요.");

    private final HttpStatus status;
    private final String code;
    private final String message;
}
