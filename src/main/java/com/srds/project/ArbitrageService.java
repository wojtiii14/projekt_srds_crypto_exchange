package com.srds.project;

import com.datastax.oss.driver.api.core.cql.Row;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class ArbitrageService {
    private static final Logger log = LoggerFactory.getLogger(ArbitrageService.class);
    private final MarketDataRepository repository;
    private final List<String> symbols;
    private final int httpPort;
    private final Deque<String> history = new ConcurrentLinkedDeque<>();
    private final ObjectMapper mapper = new ObjectMapper();
    private final DashboardWebSocketServer wsServer;
    private List<String> cachedSources = null;
    private long lastCacheUpdate = 0;
    private final int analysisWindowSeconds;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private HttpServer httpServer;

    public ArbitrageService(MarketDataRepository repository, List<String> symbols, int port) {
        this.repository = repository;
        this.symbols = symbols;
        this.httpPort = port;
        this.wsServer = new DashboardWebSocketServer(port + 1);
        this.analysisWindowSeconds = getEnv("ANALYSIS_WINDOW", 5);
    }

    private int getEnv(String key, int defaultValue) {
        String val = System.getenv(key);
        try {
            return val != null ? Integer.parseInt(val) : defaultValue;
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    public void start() throws Exception {
        wsServer.start();
        startHttpServer();
        scheduler.scheduleAtFixedRate(this::runAnalysis, 0, 1, TimeUnit.SECONDS);
        log.info(">>> Analysis Scheduler started (every 1s)");
    }

    private void startHttpServer() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress(httpPort), 0);
        
        server.createContext("/health", exchange -> {
            String response = "OK";
            exchange.sendResponseHeaders(200, response.length());
            try (var os = exchange.getResponseBody()) {
                os.write(response.getBytes(StandardCharsets.UTF_8));
            }
        });

        server.createContext("/api/arbitrage", exchange -> {
            String response = "[" + String.join(",", history) + "]";
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
            exchange.sendResponseHeaders(200, response.length());
            try (var os = exchange.getResponseBody()) {
                os.write(response.getBytes(StandardCharsets.UTF_8));
            }
        });

        server.createContext("/api/stats", exchange -> {
            Map<String, Long> stats = new HashMap<>();
            long now = System.currentTimeMillis();

            // Cache: Odświeżamy listę źródeł tylko raz na 30 sekund, aby odciążyć bazę
            if (cachedSources == null || now - lastCacheUpdate > 30000) {
                cachedSources = repository.getStoredSources();
                if (cachedSources.isEmpty()) {
                    cachedSources = List.of("BINANCE", "KRAKEN", "COINBASE"); // Fallback defaults
                }
                lastCacheUpdate = now;
            }
            for (String src : cachedSources) {
                stats.put(src.toLowerCase(), repository.getCountForSource(src));
            }
            String response = mapper.writeValueAsString(stats);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, response.length());
            try (var os = exchange.getResponseBody()) {
                os.write(response.getBytes(StandardCharsets.UTF_8));
            }
        });

        server.createContext("/", exchange -> {
            if (!"/".equals(exchange.getRequestURI().getPath())) {
                exchange.sendResponseHeaders(404, -1);
                return;
            }
            try (InputStream is = getClass().getClassLoader().getResourceAsStream("index.html")) {
                byte[] bytes = is != null ? is.readAllBytes() : "<h1>Index not found</h1>".getBytes();
                exchange.sendResponseHeaders(200, bytes.length);
                try (var os = exchange.getResponseBody()) {
                    os.write(bytes);
                }
            }
        });
        server.start();
        this.httpServer = server;
        log.info(">>> Web Server started on port {}", httpPort);
    }

    public void stop() {
        log.info("Stopping ArbitrageService...");
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(2, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
        }
        if (httpServer != null) {
            httpServer.stop(0);
        }
        try { wsServer.stop(); } catch (Exception e) { log.error("Error stopping WS Server", e); }
    }

    private void runAnalysis() {
        try {
            for (String symbol : symbols) {
                analyzeSymbol(symbol);
            }
        } catch (Exception e) {
            log.error("Analysis error:", e);
        }
    }

    private void analyzeSymbol(String symbol) {
        String upperSymbol = symbol.toUpperCase();
        var rs = repository.getTicksSince(upperSymbol, Instant.now().minusSeconds(analysisWindowSeconds));

        String coordinator = "Unknown";
        if (rs.getExecutionInfo().getCoordinator() != null) {
            String raw = rs.getExecutionInfo().getCoordinator().getEndPoint().toString();
            coordinator = raw.contains("/") ? raw.substring(raw.lastIndexOf('/') + 1) : raw;
        }

        Map<String, SourceStats> sourceStats = new HashMap<>();

        for (Row row : rs) {
            String source = row.getString("source");
            double price = row.getDouble("price");
            double qty = row.getDouble("quantity");
            Instant ingestionTime = row.getInstant("timestamp");
            // Schema does not have event_timestamp, using ingestionTime (latency=0)
            sourceStats.computeIfAbsent(source, k -> new SourceStats()).add(price, qty, ingestionTime, ingestionTime);
        }

        // --- Fetch Recent Sniper Orders ---
        var ordersRs = repository.getRecentOrders(upperSymbol, 20);
        List<SniperOrder> recentOrders = new ArrayList<>();
        for (Row row : ordersRs) {
            recentOrders.add(new SniperOrder(
                row.getInstant("time_bucket").toString(),
                row.getString("bot_id"),
                (double) row.getInt("price_level") // Cast int price_level to double for display
            ));
        }

        Map<String, Double> avgPrices = new HashMap<>();
        Map<String, Double> totalVolumes = new HashMap<>();
        Map<String, Integer> counts = new HashMap<>();
        Map<String, Long> avgLatencies = new HashMap<>();

        sourceStats.forEach((source, stats) -> {
            String key = source.toLowerCase();
            avgPrices.put(key, stats.getAveragePrice());
            totalVolumes.put(key, stats.totalVolume);
            counts.put(key, stats.count);
            avgLatencies.put(key, stats.getAverageLatency());
        });

        List<Double> validPrices = sourceStats.values().stream()
                .map(SourceStats::getAveragePrice)
                .filter(p -> p > 0)
                .collect(Collectors.toList());

        double diffPercent = 0.0;
        if (validPrices.size() >= 2) {
            double minPrice = validPrices.stream().min(Double::compare).get();
            double maxPrice = validPrices.stream().max(Double::compare).get();
            diffPercent = ((maxPrice - minPrice) / maxPrice) * 100;
        }

        long avgTotalLatency = (long) sourceStats.values().stream().mapToLong(SourceStats::getAverageLatency).average().orElse(0.0);

        if (!sourceStats.isEmpty() || !recentOrders.isEmpty()) {
            log.info(">>> [ARBITRAGE] {} | Sources: {} | Orders: {} | Diff: {:.4f}% | Avg Latency: {}ms | Coord: {}",
                    upperSymbol, sourceStats.size(), recentOrders.size(), diffPercent, avgTotalLatency, coordinator);
            updateHistory(upperSymbol, avgPrices, diffPercent, coordinator, counts, totalVolumes, avgLatencies, recentOrders);
        } else {
            log.info(">>> [ANALYSIS] {} | Waiting... | Coord: {}", upperSymbol, coordinator);
        }
    }

    private void updateHistory(String symbol, Map<String, Double> prices, double diff, String coord,
                               Map<String, Integer> counts, Map<String, Double> volumes, Map<String, Long> avgLatencies, List<SniperOrder> orders) {
        try {
            ArbitrageDTO dto = new ArbitrageDTO(System.currentTimeMillis(), symbol, prices, diff, coord, counts, volumes, avgLatencies, orders);
            String json = mapper.writeValueAsString(dto);
            
            // Broadcast to WebSocket clients
            wsServer.broadcast(json);

            // Keep a history for polling clients
            history.addFirst(json);
            if (history.size() > 50) {
                history.removeLast();
            }
        } catch (Exception e) {
            log.error("Error creating or broadcasting JSON", e);
        }
    }

    private static class SourceStats {
        double sumPrice = 0;
        double totalVolume = 0;
        long totalLatencyMs = 0;
        int count = 0;
        int latencyCount = 0;

        void add(double price, double qty, Instant ingestionTime, Instant eventTime) {
            sumPrice += price;
            totalVolume += qty;
            if (ingestionTime != null && eventTime != null) {
                totalLatencyMs += Duration.between(eventTime, ingestionTime).toMillis();
                latencyCount++;
            }
            count++;
        }

        double getAveragePrice() {
            return count > 0 ? sumPrice / count : 0.0;
        }

        long getAverageLatency() {
            return latencyCount > 0 ? totalLatencyMs / latencyCount : 0;
        }
    }

    private record ArbitrageDTO(long timestamp, String symbol, Map<String, Double> prices, double diff, String coord,
                                Map<String, Integer> counts, Map<String, Double> volumes, Map<String, Long> avgLatencies, List<SniperOrder> orders) {}

    private record SniperOrder(String time, String botId, double price) {}
}