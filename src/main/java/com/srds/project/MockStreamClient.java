package com.srds.project;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class MockStreamClient extends WebSocketClient {
    private static final Logger log = LoggerFactory.getLogger(MockStreamClient.class);
    private final MarketDataRepository repository;
    private final ObjectMapper mapper = new ObjectMapper();
    private final AtomicLong tickCounter = new AtomicLong(0);
    private final AtomicLong saveTickCounter = new AtomicLong(0);
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    public MockStreamClient(URI serverUri, MarketDataRepository repository) {
        super(serverUri);
        this.repository = repository;
    }

    @Override
    public void onOpen(ServerHandshake handshakedata) {
        log.info("Connected to Mock Exchange Stream!");
        scheduler.scheduleAtFixedRate(() -> {
            long count = tickCounter.getAndSet(0);
            if (count > 0) {
                repository.incrementTickCount("MOCK_EXCHANGE", count);
            }
        }, 5, 5, TimeUnit.SECONDS);
    }

    @Override
    public void onMessage(String message) {
        try {
            JsonNode node = mapper.readTree(message);
            if (node.has("type") && "ticker".equals(node.get("type").asText())) {
                tickCounter.incrementAndGet(); // Always count every tick for the total stats

                // FIX: Zapisujemy każdy tick (zamiast co 10-ty), aby Mock Exchange był
                // natychmiast widoczny na Dashboardzie.
                if (saveTickCounter.incrementAndGet() % 1 == 0) {
                    String symbol = node.get("symbol").asText();
                    double price = node.get("price").asDouble();
                    double quantity = node.get("quantity").asDouble();
                    Instant eventTime = node.has("timestamp") ? Instant.parse(node.get("timestamp").asText()) : null;

                    repository.saveTick(symbol, price, quantity, "MOCK_EXCHANGE", eventTime);
                }
            }
        } catch (Exception e) {
            log.error("Error processing message: {}", message, e);
        }
    }

    @Override public void onClose(int code, String reason, boolean remote) {
        log.warn("Mock Stream closed: {}. Reconnecting in 3s...", reason);
        // Don't shutdown the scheduler, we want to reuse it on reconnect.

        // Attempt to reconnect in a new thread to avoid blocking the WebSocket thread.
        new Thread(() -> {
            try {
                Thread.sleep(3000);
                this.reconnect();
            } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }).start();
    }
    @Override public void onError(Exception ex) {
        log.error("MockStreamClient error", ex);
    }
}