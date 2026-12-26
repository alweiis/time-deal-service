package com.example.timedeal.support;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.DynamicPropertyRegistrar;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.kafka.ConfluentKafkaContainer;

/**
 * 통합 테스트가 쓸 MySQL, Redis, Kafka를 컨테이너로 띄운다
 */
@TestConfiguration(proxyBeanMethods = false)
public class TestcontainersConfig {

    private static final int REDIS_PORT = 6379;

    // 테스트 클래스마다 스프링 컨텍스트가 달라도 컨테이너는 하나씩만 띄우려고 static으로 둔다
    private static final MySQLContainer<?> MYSQL = new MySQLContainer<>("mysql:8.4");
    private static final GenericContainer<?> REDIS =
            new GenericContainer<>("redis:alpine").withExposedPorts(REDIS_PORT);
    private static final ConfluentKafkaContainer KAFKA =
            new ConfluentKafkaContainer("confluentinc/cp-kafka:7.4.4");

    @Bean
    @ServiceConnection
    MySQLContainer<?> mysqlContainer() {
        return MYSQL;
    }

    @Bean
    @ServiceConnection
    ConfluentKafkaContainer kafkaContainer() {
        return KAFKA;
    }

    @Bean
    GenericContainer<?> redisContainer() {
        return REDIS;
    }

    // Redisson은 @ServiceConnection의 접속 정보를 쓰지 않아, 컨테이너 주소를 설정값으로 직접 넘긴다
    @Bean
    DynamicPropertyRegistrar redisProperties(GenericContainer<?> redisContainer) {
        return registry -> {
            registry.add("spring.data.redis.host", redisContainer::getHost);
            registry.add("spring.data.redis.port", () -> redisContainer.getMappedPort(REDIS_PORT));
        };
    }
}
