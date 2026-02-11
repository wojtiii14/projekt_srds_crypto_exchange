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

public class BinanceStreamClient extends WebSocketClient {
    private static final Logger log = LoggerFactory.getLogger(BinanceStreamClient.class);
    private final MarketDataRepository repository;
    private final ObjectMapper mapper = new ObjectMapper();
    private final AtomicLong tickCounter = new AtomicLong(0);
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    public BinanceStreamClient(URI serverUri, MarketDataRepository repository) {
        super(serverUri);
        this.repository = repository;
    }

    @Override
    public void onOpen(ServerHandshake handshakedata) {
        log.info("Connected to Binance WebSocket!");
        scheduler.scheduleAtFixedRate(() -> {
            long count = tickCounter.getAndSet(0);
            if (count > 0) {
                repository.incrementTickCount("BINANCE", count);
            }
        }, 5, 5, TimeUnit.SECONDS);
    }

    @Override
    public void onMessage(String message) {
        try {
            JsonNode root = mapper.readTree(message);
            JsonNode node = root.has("data") ? root.get("data") : root;

            if (node.has("p") && node.has("s")) {
                String symbol = node.get("s").asText();
                double price = node.get("p").asDouble();
                Instant eventTime = node.has("E") ? Instant.ofEpochMilli(node.get("E").asLong()) : null;

                repository.saveTick(symbol, price, 0.0, "BINANCE", eventTime);
                tickCounter.incrementAndGet();
            }
        } catch (Exception e) {
            log.error("Error parsing message: {}", message, e);
        }
    }

    @Override
    public void onClose(int code, String reason, boolean remote) {
        log.info("Connection closed: {} - {}", code, reason);
        scheduler.shutdown();
    }

    @Override
    public void onError(Exception ex) {
        log.error("BinanceStreamClient error", ex);
    }
}