package com.example.timedeal.domain.product.service;

import com.example.timedeal.common.exception.BusinessException;
import com.example.timedeal.common.exception.ErrorCode;
import lombok.RequiredArgsConstructor;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.stereotype.Service;

import java.util.concurrent.ThreadLocalRandom;

@Service
@RequiredArgsConstructor
public class OptimisticLockFacade {

    private static final int MAX_ATTEMPTS = 5;

    private final ProductService productService;

    // 충돌하면 일정 시간 범위 내에서 기다렸다가 다시 시도하고, 모두 5번 실패하면 예외를 던진다.
    public void decreaseStock(Long id, Long quantity) {
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            try {
                productService.decreaseStockWithOptimisticLock(id, quantity);
                return;
            } catch (OptimisticLockingFailureException e) {
                if (attempt == MAX_ATTEMPTS) break;
                try {
                    Thread.sleep(50 + ThreadLocalRandom.current().nextLong(50));   // 50~99ms
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new BusinessException(ErrorCode.INTERNAL_SERVER_ERROR, ie);
                }
            }
        }
        throw new BusinessException(ErrorCode.STOCK_CONFLICT);
    }
}
