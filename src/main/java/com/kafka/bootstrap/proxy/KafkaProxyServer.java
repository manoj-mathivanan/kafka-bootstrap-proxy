package com.kafka.bootstrap.proxy;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Slf4j
@Component
public class KafkaProxyServer implements CommandLineRunner {
    
    @Value("${kafka.proxy.listen.port}")
    private int listenPort;
    
    @Value("${kafka.proxy.listen.host:localhost}")
    private String listenHost;
    
    @Value("${kafka.proxy.target.host}")
    private String targetHost;
    
    @Value("${kafka.proxy.target.port}")
    private int targetPort;
    
    private final ExecutorService executorService = Executors.newCachedThreadPool();
    private volatile boolean running = true;
    
    @Override
    public void run(String... args) throws Exception {
        log.info("==========================================");
        log.info("Starting Kafka Proxy Server");
        log.info("Listening on port: {}", listenPort);
        log.info("Forwarding to: {}:{}", targetHost, targetPort);
        log.info("==========================================");
        
        try (ServerSocket serverSocket = new ServerSocket(listenPort)) {
            log.info("Kafka Proxy Server is ready and listening...");
            
            while (running) {
                try {
                    // Accept client connection
                    Socket clientSocket = serverSocket.accept();
                    log.info("New connection from: {}", clientSocket.getRemoteSocketAddress());
                    
                    // Handle connection in a separate thread
                    KafkaConnectionHandler handler = new KafkaConnectionHandler(
                        clientSocket, targetHost, targetPort, listenHost, listenPort);
                    executorService.submit(handler);
                    
                } catch (Exception e) {
                    if (running) {
                        log.error("Error accepting connection: {}", e.getMessage());
                    }
                }
            }
        } catch (Exception e) {
            log.error("Fatal error in proxy server", e);
            throw e;
        } finally {
            executorService.shutdown();
        }
    }
    
    public void stop() {
        log.info("Stopping Kafka Proxy Server...");
        running = false;
        executorService.shutdown();
    }
}
