package com.example.timedeal.support;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.testcontainers.containers.MySQLContainer;

/**
 * 통합 테스트가 쓸 MySQL을 컨테이너로 띄운다
 */
@TestConfiguration(proxyBeanMethods = false)
public class TestcontainersConfig {

    // 테스트 클래스마다 스프링 컨텍스트가 달라도 컨테이너는 하나만 띄우려고 static으로 둔다
    private static final MySQLContainer<?> MYSQL = new MySQLContainer<>("mysql:8.4");

    @Bean
    @ServiceConnection
    MySQLContainer<?> mysqlContainer() {
        return MYSQL;
    }
}
