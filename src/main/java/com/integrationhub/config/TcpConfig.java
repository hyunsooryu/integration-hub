package com.integrationhub.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.integration.ip.tcp.connection.TcpNioClientConnectionFactory;

@Configuration
public class TcpConfig {

    @Value("${fep.server.ip:127.0.0.1}") // 9999 포트 Mock 서버 주소
    private String host;

    @Value("${fep.server.port:9999}")
    private int port;

    @Bean
    public TcpNioClientConnectionFactory nioCF() {
        // NIO 방식을 사용하는 클라이언트 커넥션 팩토리
        TcpNioClientConnectionFactory factory = new TcpNioClientConnectionFactory(host, port);
        factory.setUsingDirectBuffers(true); // 성능 최적화
        factory.setSingleUse(false);         // 연결 유지 (중요!)



        return factory;
    }
}

