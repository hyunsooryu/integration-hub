package com.integrationhub.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.integration.config.EnableIntegration;
import org.springframework.integration.dsl.IntegrationFlow;
import org.springframework.integration.dsl.IntegrationFlows;
import org.springframework.integration.dsl.MessageChannels;
import org.springframework.integration.handler.GenericHandler;
import org.springframework.integration.handler.LoggingHandler;
import org.springframework.integration.http.dsl.Http;
import org.springframework.integration.ip.dsl.Tcp;
import org.springframework.integration.ip.tcp.TcpOutboundGateway;
import org.springframework.integration.ip.tcp.connection.TcpNioClientConnectionFactory;
import org.springframework.integration.ip.tcp.connection.TcpNioServerConnectionFactory;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.integration.transformer.GenericTransformer;
import org.springframework.messaging.MessageHandler;
import org.springframework.messaging.MessageHeaders;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.util.MultiValueMap;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;

import static org.springframework.integration.dsl.IntegrationFlows.*;


@Configuration
@EnableIntegration
public class FepTestConfig {

    @Bean
    public Executor fepTaskExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(40);
        executor.setMaxPoolSize(100);
        executor.setQueueCapacity(0);
        executor.setThreadNamePrefix("FEP-WORKER-");
    //    executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        executor.initialize();
        return executor;
    }

    // [FLOW 1] 송신 Flow - 흐름이 절대 끊기지 않는 구조
    @Bean
    public IntegrationFlow fepSendFlow(Executor fepTaskExecutor, TcpNioClientConnectionFactory nioCF) {
        return IntegrationFlows
                .from(Http.inboundChannelAdapter("/verify")
                        .statusCodeExpression("T(org.springframework.http.HttpStatus).ACCEPTED"))

                // STAGE 1: handle 대신 log()를 쓰거나 메시지를 그대로 통과시키는 로직 사용
                .log(LoggingHandler.Level.INFO, "FEP_REQUEST", m -> "[STAGE 1] 톰캣 스레드: " + Thread.currentThread().getName())

                .channel(MessageChannels.executor(fepTaskExecutor))

                // STAGE 2: transform은 무조건 다음으로 넘어가므로 안전함
                .<Object, byte[]>transform(payload -> {
                    System.out.println("[STAGE 2] 전문 조립 스레드: " + Thread.currentThread().getName());
                    if (payload instanceof MultiValueMap) {
                        MultiValueMap<String, String> map = (MultiValueMap<String, String>) payload;
                        String message = "CUST_ID=" + map.getFirst("custId") + "|REQ_TP=" + map.getFirst("reqTp");
                        return message.getBytes(StandardCharsets.UTF_8);
                    }
                    return "EMPTY_DATA".getBytes();
                })

                // 🔥 마지막 종착지는 반드시 handle로 마무리
                .handle(Tcp.outboundAdapter(nioCF))
                .get();
    }

    @Bean
    public IntegrationFlow fepReceiveFlow(TcpNioClientConnectionFactory nioCF) {
        return IntegrationFlows
                .from(Tcp.inboundAdapter(nioCF))
                // 에러가 나더라도 로그를 찍을 수 있도록 에러 채널 설정 추가 가능
                .handle(m -> {
                    // 이 로그가 찍히는지 무조건 확인!
                    System.out.println("======= [데이터 감지됨] =======");
                    System.out.println("[STAGE 3] 스레드: " + Thread.currentThread().getName());

                    Object payload = m.getPayload();
                    if (payload instanceof byte[]) {
                        System.out.println("응답 내용: " + new String((byte[]) payload));
                    } else {
                        System.out.println("응답 타입이 다름: " + payload.getClass().getName());
                    }
                })
                .get();
    }

    @Bean
    public TcpNioServerConnectionFactory nioServerCF() {
        TcpNioServerConnectionFactory factory = new TcpNioServerConnectionFactory(9999);
        factory.setUsingDirectBuffers(true);
        factory.setSingleUse(false); // 🔥 소켓 유지의 핵심!
        return factory;
    }

    // 2. Mock 서버 Flow: Gateway 대신 Adapter 2개로 쪼개기
    @Bean
    public IntegrationFlow tcpMockServer(TcpNioServerConnectionFactory nioServerCF) {
        return IntegrationFlows.from(Tcp.inboundAdapter(nioServerCF)) // 받는 문
                .channel(c -> c.executor(Executors.newCachedThreadPool())) // 멀티스레드 대기
                .handle((payload, headers) -> {
                    System.out.println("[MockServer] 데이터 수신! 40초 대기 후 돌려줌");
                    try { Thread.sleep(40000); } catch (InterruptedException e) {}

                    // 받은 payload에 엔터(\r\n) 붙여서 돌려주기 (해석기 일치용)
                    String res = new String((byte[]) payload) + "\r\n";
                    return MessageBuilder.withPayload(res.getBytes())
                            .copyHeaders(headers) // 중요: 받은 헤더(Connection ID 등)를 그대로 넘겨야 같은 소켓으로 나감
                            .build();
                })
                .handle(Tcp.outboundAdapter(nioServerCF)) // 쏘는 문
                .get();
    }
}
