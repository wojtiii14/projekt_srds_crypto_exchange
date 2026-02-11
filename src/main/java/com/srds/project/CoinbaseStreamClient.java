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

public class CoinbaseStreamClient extends WebSocketClient {
    private static final Logger log = LoggerFactory.getLogger(CoinbaseStreamClient.class);
    private final MarketDataRepository repository;
    private final ObjectMapper mapper = new ObjectMapper();
    private final AtomicLong tickCounter = new AtomicLong(0);
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    public CoinbaseStreamClient(URI serverUri, MarketDataRepository repository) {
        super(serverUri);
        this.repository = repository;
    }

    @Override
    public void onOpen(ServerHandshake handshakedata) {
        log.info("Connected to Coinbase WebSocket!");
        String subscribeMsg = "{\"type\": \"subscribe\", \"product_ids\": [\"BTC-USD\", \"ETH-USD\"], \"channels\": [\"ticker\"]}";
        send(subscribeMsg);

        scheduler.scheduleAtFixedRate(() -> {
            long count = tickCounter.getAndSet(0);
            if (count > 0) {
                repository.incrementTickCount("COINBASE", count);
            }
        }, 5, 5, TimeUnit.SECONDS);
    }

    @Override
    public void onMessage(String message) {
        try {
            JsonNode node = mapper.readTree(message);

            if (node.has("type") && "ticker".equals(node.get("type").asText()) && node.has("price")) {
                String productId = node.get("product_id").asText();
                double price = node.get("price").asDouble();
                double quantity = node.has("last_size") ? node.get("last_size").asDouble() : 0.0;
                Instant eventTime = node.has("time") ? Instant.parse(node.get("time").asText()) : null;

                String symbol = normalizeSymbol(productId);

                repository.saveTick(symbol, price, quantity, "COINBASE", eventTime);
                tickCounter.incrementAndGet();
            }
        } catch (Exception e) {
            log.debug("Error parsing message (may be a non-ticker message): {}", message, e);
        }
    }

    private String normalizeSymbol(String coinbasePair) {
        return coinbasePair.replace("-", "").replace("USD", "USDT");
    }

    @Override
    public void onClose(int code, String reason, boolean remote) {
        log.info("Coinbase closed: {} - {}", code, reason);
        scheduler.shutdown();
    }

    @Override
    public void onError(Exception ex) {
        log.error("CoinbaseStreamClient error", ex);
    }
}