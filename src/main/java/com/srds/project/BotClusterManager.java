package com.srds.project;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;

public class BotClusterManager {
    private static final Logger log = LoggerFactory.getLogger(BotClusterManager.class);
    private final String exchangeUrl;
    private final int botCount;
    private final String targetSymbol;
    private final double startPrice;
    private final MarketDataRepository repository;
    private WebSocketClient client;
    private ExecutorService botExecutor;

    public BotClusterManager(String exchangeUrl, int botCount, String targetSymbol, double startPrice, MarketDataRepository repository) {
        this.exchangeUrl = exchangeUrl;
        this.botCount = botCount;
        this.targetSymbol = targetSymbol;
        this.startPrice = startPrice;
        this.repository = repository;
    }

    public void start() {
        log.info(">>> Starting TraderBot Cluster ({}) with {} bots...", targetSymbol, botCount);
        
        List<TraderBot> bots = new ArrayList<>();
        for (int i = 0; i < botCount; i++) {
            // Każdy bot ma nieco inny limit ceny (symulacja różnych strategii)
            double limit = startPrice + (ThreadLocalRandom.current().nextDouble() * 500.0); 
            bots.add(new TraderBot(targetSymbol + "-Bot-" + i, targetSymbol, limit, repository));
        }

        botExecutor = Executors.newFixedThreadPool(botCount);
        connect(bots);
    }

    private void connect(List<TraderBot> bots) {
        ObjectMapper mapper = new ObjectMapper();
        try {
            client = new WebSocketClient(new URI(exchangeUrl)) {
                @Override
                public void onOpen(ServerHandshake handshakedata) { log.info("Cluster connected to Exchange!"); }
                @Override
                public void onMessage(String message) {
                    try {
                        JsonNode node = mapper.readTree(message);
                        if (node.has("type") && "ticker".equals(node.get("type").asText())) {
                            String symbol = node.get("symbol").asText();
                            double price = node.get("price").asDouble();
                            Instant timeBucket = Instant.now().truncatedTo(ChronoUnit.SECONDS);
                            
                            List<TraderBot> shuffledBots = new ArrayList<>(bots);
                            Collections.shuffle(shuffledBots);
                            shuffledBots.forEach(bot -> botExecutor.submit(() -> bot.processTick(symbol, price, timeBucket)));
                        }
                    } catch (Exception e) { log.error("Cluster error", e); }
                }
                @Override public void onClose(int code, String reason, boolean remote) {
                    log.warn("Cluster disconnected: {}. Reconnecting in 3s...", reason);
                    new Thread(() -> {
                        try { Thread.sleep(3000); } catch (InterruptedException e) {}
                        if (botExecutor != null && !botExecutor.isShutdown()) BotClusterManager.this.connect(bots);
                    }).start();
                }
                @Override public void onError(Exception ex) { log.error("Cluster error", ex); }
            };
            client.connect();
        } catch (Exception e) {
            log.error("Connection setup failed", e);
        }
    }

    public void stop() {
        if (client != null) client.close();
        if (botExecutor != null) botExecutor.shutdown();
    }
}