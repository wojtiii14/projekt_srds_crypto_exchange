package com.srds.project;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;

import java.net.URI;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.net.URI;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class KrakenStreamClient extends WebSocketClient {
    private static final Logger log = LoggerFactory.getLogger(KrakenStreamClient.class);
    private final MarketDataRepository repository;
    private final ObjectMapper mapper = new ObjectMapper();
    private final AtomicLong tickCounter = new AtomicLong(0);
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    public KrakenStreamClient(URI serverUri, MarketDataRepository repository) {
        super(serverUri);
        this.repository = repository;
    }

    @Override
    public void onOpen(ServerHandshake handshakedata) {
        log.info("Connected to Kraken WebSocket!");
        String subscribeMsg = "{\"event\":\"subscribe\", \"pair\":[\"XBT/USD\",\"ETH/USD\"], \"subscription\":{\"name\":\"trade\"}}";
        send(subscribeMsg);

        scheduler.scheduleAtFixedRate(() -> {
            long count = tickCounter.getAndSet(0);
            if (count > 0) {
                repository.incrementTickCount("KRAKEN", count);
            }
        }, 5, 5, TimeUnit.SECONDS);
    }

    @Override
    public void onMessage(String message) {
        try {
            JsonNode node = mapper.readTree(message);

            if (node.isArray() && node.size() >= 4 && node.get(2).asText().equals("trade")) {
                String pair = node.get(3).asText();
                JsonNode trades = node.get(1);

                if (trades.isArray() && !trades.isEmpty()) {
                    JsonNode lastTrade = trades.get(trades.size() - 1);
                    double price = lastTrade.get(0).asDouble();
                    double quantity = lastTrade.get(1).asDouble();
                    
                    String timeStr = lastTrade.get(2).asText();
                    BigDecimal timeBd = new BigDecimal(timeStr);
                    Instant eventTime = Instant.ofEpochMilli(timeBd.multiply(new BigDecimal(1000)).longValue());

                    String symbol = normalizeSymbol(pair);

                    repository.saveTick(symbol, price, quantity, "KRAKEN", eventTime);
                    tickCounter.incrementAndGet();
                }
            }
        } catch (Exception e) {
            log.debug("Error parsing message (may be a non-trade message): {}", message, e);
        }
    }

    private String normalizeSymbol(String krakenPair) {
        if ("XBT/USD".equals(krakenPair)) return "BTCUSDT";
        if ("ETH/USD".equals(krakenPair)) return "ETHUSDT";
        return krakenPair.replace("/", "").toUpperCase();
    }

    @Override
    public void onClose(int code, String reason, boolean remote) {
        log.info("Kraken closed: {} - {}", code, reason);
        scheduler.shutdown();
    }

    @Override
    public void onError(Exception ex) {
        log.error("KrakenStreamClient error", ex);
    }
}