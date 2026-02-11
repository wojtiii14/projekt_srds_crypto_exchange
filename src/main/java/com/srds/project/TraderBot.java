package com.srds.project;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.concurrent.ThreadLocalRandom;

public class TraderBot {
    private static final Logger log = LoggerFactory.getLogger(TraderBot.class);
    private final String botId;
    private final String targetSymbol;
    private final double limitPrice;
    private final MarketDataRepository repository;

    public TraderBot(String botId, String targetSymbol, double limitPrice, MarketDataRepository repository) {
        this.botId = botId;
        this.targetSymbol = targetSymbol;
        this.limitPrice = limitPrice;
        this.repository = repository;
    }

    public void processTick(String symbol, double currentPrice, Instant timeBucket) {
        if (!symbol.equals(targetSymbol)) {
            return; // To nie moja waluta -> ignoruję
        }

        if (currentPrice >= limitPrice) {
            return; // Cena za wysoka, ignorujemy
        }
        
        try {
            // Price Bucketing: Zaokrąglamy cenę do liczby całkowitej (np. 90123.45 -> 90123)
            // To tworzy "wąskie gardło" - wszyscy celujący w tę samą cenę walczą o jeden rekord.
            int priceLevel = (int) currentPrice;
            double volume = 1.0; // Przykładowy wolumen

            // Krok 1: Optymistyczny Zapis (The Write)
            // Zakładamy, że się uda. Wysyłamy INSERT asynchronicznie.
            repository.saveSniperOrder(symbol, timeBucket, priceLevel, botId, volume);
            
            // Krok 2: Propagacja (The Wait)
            // Czekamy, aż Cassandra rozwiąże konflikty LWW (Last Write Wins) i zreplikuje dane.
            // FIX: Zwiększamy czas oczekiwania (100-300ms), aby dać bazie czas na spójność.
            Thread.sleep(ThreadLocalRandom.current().nextInt(100, 300));
            
            // Krok 3: Weryfikacja (The Verify)
            // Czytamy stan z bazy, aby sprawdzić, czy nasz zapis przetrwał.
            String winner = repository.getOrderWinner(symbol, timeBucket, priceLevel);
            if (botId.equals(winner)) {
                log.info("VERIFIED: I am the owner. Slot: {} @ {}", timeBucket, priceLevel);
            } else {
                log.info("CONFLICT: I lost to {}. Retrying next slot.", winner);
            }
        } catch (Exception e) {
            log.error("Bot error", e);
        }
    }
}