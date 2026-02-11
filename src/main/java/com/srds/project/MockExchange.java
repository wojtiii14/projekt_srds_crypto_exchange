package com.srds.project;

import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.datastax.oss.driver.api.core.cql.Row;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

public class MockExchange extends WebSocketServer {
    private static final Logger log = LoggerFactory.getLogger(MockExchange.class);
    private final ObjectMapper mapper = new ObjectMapper();
    private final Map<String, Double> prices = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private final MarketDataRepository repository;

    public MockExchange(int port, MarketDataRepository repository) {
        super(new InetSocketAddress(port));
        this.repository = repository;
        // Ceny początkowe
        prices.put("BTCUSDT", getEnv("START_PRICE_BTC", 90000.0));
        prices.put("ETHUSDT", getEnv("START_PRICE_ETH", 3000.0));
    }

    @Override
    public void onStart() {
        log.info("Mock Exchange Server started on port: {}", getPort());
        
        // Attempt to initialize with real market prices if available
        initializePrices();
        
        // Symulacja ruchu rynku (Random Walk) co 1s
        scheduler.scheduleAtFixedRate(this::broadcastAllTickers, 0, 1000, TimeUnit.MILLISECONDS);
    }

    @Override
    public void onOpen(WebSocket conn, ClientHandshake handshake) {
        log.info("New connection: {}", conn.getRemoteSocketAddress());
    }

    @Override
    public void onMessage(WebSocket conn, String message) {
        try {
            var node = mapper.readTree(message);
            if (node.has("type") && "order".equals(node.get("type").asText())) {
                String side = node.get("side").asText();
                String symbol = node.get("symbol").asText();

                updatePrice(symbol, side);
                broadcastTicker(symbol);
            }
        } catch (Exception e) {
            log.error("Error processing message: {}", message, e);
        }
    }

    private void updatePrice(String symbol, String side) {
        prices.compute(symbol, (k, v) -> {
            double current = (v != null) ? v : 1000.0;
            double impact = current * 0.0005; // 0.05% impact
            double noise = (ThreadLocalRandom.current().nextDouble() - 0.5) * impact * 0.5;

            if ("buy".equals(side)) {
                return current + impact + noise;
            } else {
                return current - impact + noise;
            }
        });
    }

    private void broadcastTicker(String symbol) {
        Double price = prices.get(symbol);
        if (price != null) {
            sendTicker(symbol, price);
        }
    }

    private void broadcastAllTickers() {
        for (String symbol : prices.keySet()) {
            double price = prices.get(symbol);
            // 1. Pobierz realną cenę rynkową (średnia z ostatniej 1s z Binance/Kraken/Coinbase)
            double realPrice = getRealMarketPrice(symbol);
            
            // 2. Użyj realnej ceny jako bazy (jeśli dostępna), w przeciwnym razie użyj ostatniej lokalnej
            double basePrice = (realPrice > 0) ? realPrice : price;

            // Random Walk (Szum)
            double noise = (ThreadLocalRandom.current().nextDouble() - 0.5) * (basePrice * 0.0002);
            double newPrice = basePrice + noise;
            
            prices.put(symbol, newPrice);
            sendTicker(symbol, newPrice);
        }
    }

    private void initializePrices() {
        for (String symbol : prices.keySet()) {
            double realPrice = getRealMarketPrice(symbol);
            if (realPrice > 0) {
                prices.put(symbol, realPrice);
                log.info("Initialized {} price to {}", symbol, realPrice);
            }
        }
    }

    private double getRealMarketPrice(String symbol) {
        if (repository == null) return -1.0;
        try {
            // FIX: Zwiększamy okno do 60 sekund. 1 sekunda to za mało przy opóźnieniach sieci/bazy.
            var rs = repository.getTicksSince(symbol, Instant.now().minusSeconds(60));
            double sum = 0;
            int count = 0;
            for (Row row : rs) {
                // Ignorujemy własne dane (MOCK_EXCHANGE), żeby nie wpaść w pętlę sprzężenia zwrotnego
                if (!"MOCK_EXCHANGE".equals(row.getString("source"))) {
                    sum += row.getDouble("price");
                    count++;
                }
            }
            if (count == 0) {
                // Opcjonalnie: log.debug("No real market data for {} in last 60s", symbol);
            }
            return count > 0 ? sum / count : -1.0;
        } catch (Exception e) {
            log.warn("Could not fetch real market price for {}", symbol, e);
            return -1.0;
        }
    }

    private void sendTicker(String symbol, double price) {
        try {
            double quantity = 0.1 + ThreadLocalRandom.current().nextDouble() * 2.0;

            ObjectNode json = mapper.createObjectNode();
            json.put("type", "ticker");
            json.put("symbol", symbol);
            json.put("price", price);
            json.put("quantity", quantity);
            json.put("timestamp", Instant.now().toString());
            json.put("source", "MOCK_EXCHANGE");

            broadcast(mapper.writeValueAsString(json));
        } catch (Exception e) {
            log.error("Error broadcasting ticker for {}", symbol, e);
        }
    }

    @Override public void onClose(WebSocket conn, int code, String reason, boolean remote) {
        log.info("Closed connection: {} with code {}", conn.getRemoteSocketAddress(), code);
    }
    @Override public void onError(WebSocket conn, Exception ex) {
        log.error("An error occurred on connection {}:", conn != null ? conn.getRemoteSocketAddress() : "unknown", ex);
    }

    private double getEnv(String key, double defaultValue) {
        String val = System.getenv(key);
        try {
            return val != null ? Double.parseDouble(val) : defaultValue;
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    public void terminate() {
        log.info("Stopping MockExchange...");
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(2, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
        }
        try { this.stop(); } catch (Exception e) { log.error("Error stopping WS Server", e); }
    }
}