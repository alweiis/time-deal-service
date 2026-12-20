package com.example.timedeal.support;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

// 여러 테스트 클래스가 같은 방식으로 동시 요청을 보내기 위한 헬퍼
public final class ConcurrencyTestSupport {

    private ConcurrencyTestSupport() {
    }

    // 작업을 스레드 32개로 threadCount번 동시에 실행하고, 성공·실패 수와 실패 예외를 모아 돌려준다.
    // 30초 안에 끝나지 않으면 테스트를 실패시킨다.
    public static ConcurrencyResult runConcurrently(Runnable task, int threadCount) throws InterruptedException {
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failureCount = new AtomicInteger(0);
        List<Exception> failures = Collections.synchronizedList(new ArrayList<>());

        ExecutorService executorService = Executors.newFixedThreadPool(32);
        CountDownLatch latch = new CountDownLatch(threadCount);
        try {
            for (int i = 0; i < threadCount; i++) {
                executorService.submit(() -> {
                    try {
                        task.run();
                        successCount.incrementAndGet();
                    } catch (Exception e) {
                        failureCount.incrementAndGet();
                        failures.add(e);
                    } finally {
                        latch.countDown();
                    }
                });
            }
            boolean completed = latch.await(30, TimeUnit.SECONDS);
            assertThat(completed)
                    .as("작업 %d건 중 %d건이 30초 안에 끝나지 않았다", threadCount, latch.getCount())
                    .isTrue();
        } finally {
            executorService.shutdown();
            if (!executorService.awaitTermination(5, TimeUnit.SECONDS)) {
                executorService.shutdownNow();
            }
        }
        return new ConcurrencyResult(successCount.get(), failureCount.get(), List.copyOf(failures));
    }

    // 동시 실행이 모두 끝난 뒤의 결과. 실패 목록은 바꿀 수 없다.
    public record ConcurrencyResult(int successCount, int failureCount, List<Exception> failures) {
    }
}