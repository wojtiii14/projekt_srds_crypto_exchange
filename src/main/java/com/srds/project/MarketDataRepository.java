package com.srds.project;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.LongAdder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MarketDataRepository {
    private static final Logger log = LoggerFactory.getLogger(MarketDataRepository.class);
    private final CqlSession session;
    private final PreparedStatement insertStmt;
    private final PreparedStatement selectStmt;
    private final PreparedStatement selectTimeStmt;
    private final PreparedStatement updateStatsStmt;
    private final PreparedStatement insertOrderStmt;
    private final PreparedStatement selectOrderStmt;
    private final PreparedStatement selectBucketOrdersStmt;
    
    // Bufor do zliczania ticków w pamięci (High Performance Counter)
    private final ConcurrentHashMap<String, LongAdder> tickBuffer = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    public MarketDataRepository(CqlSession session) {
        this.session = session;
        // Prepare the statement once to save overhead
        this.insertStmt = session.prepare(
            "INSERT INTO crypto_ks.market_data (symbol, timestamp, price, quantity, source) VALUES (?, ?, ?, ?, ?)"
        );
        this.selectStmt = session.prepare(
            "SELECT * FROM crypto_ks.market_data WHERE symbol = ? ORDER BY timestamp DESC LIMIT ?"
        );
        this.selectTimeStmt = session.prepare(
            "SELECT * FROM crypto_ks.market_data WHERE symbol = ? AND timestamp > ? ORDER BY timestamp DESC"
        );
        this.updateStatsStmt = session.prepare(
            "UPDATE crypto_ks.source_statistics SET total_ticks = total_ticks + ? WHERE source = ?"
        );
        this.insertOrderStmt = session.prepare(
            "INSERT INTO crypto_ks.orders (symbol, time_bucket, price_level, bot_id, volume, created_at) VALUES (?, ?, ?, ?, ?, ?)"
        );
        this.selectOrderStmt = session.prepare(
            "SELECT bot_id FROM crypto_ks.orders WHERE symbol = ? AND time_bucket = ? AND price_level = ?"
        );
        this.selectBucketOrdersStmt = session.prepare(
            "SELECT * FROM crypto_ks.orders WHERE symbol = ? AND time_bucket = ?"
        );
        
        // Uruchamiamy zadanie w tle: co 5 sekund wysyłamy liczniki do bazy
        scheduler.scheduleAtFixedRate(this::flushCounts, 5, 5, TimeUnit.SECONDS);
    }

    public void saveTick(String symbol, double price, String source) {
        // Dla wstecznej kompatybilności (Binance/Kraken) losujemy ilość
        saveTick(symbol, price, 0.1 + (ThreadLocalRandom.current().nextDouble() * 1.9), source);
    }

    public void saveTick(String symbol, double price, double quantity, String source) {
        saveTick(symbol, price, quantity, source, Instant.now());
    }

    public void saveTick(String symbol, double price, double quantity, String source, Instant timestamp) {
        // FIX 1: Normalizacja symbolu do UPPERCASE (np. btcusdt -> BTCUSDT).
        // Bez tego Analyzer (szukający BTCUSDT) nie widzi danych zapisanych jako małe litery.
        String normalizedSymbol = symbol.toUpperCase();

        // FIX 2: Automatyczna aktualizacja statystyk.
        // Gwarantuje, że licznik rośnie nawet jeśli Ingester zapomni wywołać incrementTickCount.
        incrementTickCount(source, 1);

        if (timestamp == null) {
            timestamp = Instant.now();
        }

        // KLUCZOWY ELEMENT WYDAJNOŚCI:
        // Używamy executeAsync. Nie blokujemy wątku czekając na potwierdzenie z bazy.
        // Dzięki temu jeden wątek może wysłać tysiące zapytań na sekundę.
        // Sterownik Cassandry zarządza pulą połączeń i wysyła dane równolegle.
        // Async execution is crucial for high-throughput ingestion
        session.executeAsync(
            insertStmt.bind(normalizedSymbol, timestamp, price, quantity, source)
        ).whenComplete((result, error) -> {
            if (error != null) {
                log.error("!!! INSERT ERROR [{}]: {}", normalizedSymbol, error.getMessage());
            } else {
                // Odkomentowane, abyś miał pewność, że dane trafiają do bazy
                log.debug("Saved: {} ${} [{}]", normalizedSymbol, price, source);
            }
        });
    }

    public void incrementTickCount(String source, long count) {
        tickBuffer.computeIfAbsent(source, k -> new LongAdder()).add(count);
    }

    private void flushCounts() {
        tickBuffer.forEach((source, adder) -> {
            long count = adder.sumThenReset();
            if (count > 0) {
                // Aktualizacja tabeli typu COUNTER (bardzo szybka)
                session.executeAsync(updateStatsStmt.bind(count, source));
            }
        });
    }

    public ResultSet getLastTicks(String symbol, int limit) {
        return session.execute(selectStmt.bind(symbol, limit));
    }

    public ResultSet getTicksSince(String symbol, Instant since) {
        return session.execute(selectTimeStmt.bind(symbol, since));
    }

    public long getCountForSource(String source) {
        // Pobieramy dane z tabeli statystyk zamiast skanować całą tabelę market_data
        try {
            // Czytamy z tabeli counter
            Row row = session.execute("SELECT total_ticks FROM crypto_ks.source_statistics WHERE source = '" + source + "'").one();
            return row != null ? row.getLong(0) : 0;
        } catch (Exception e) {
            log.error("Error getting count for {}: {}", source, e.getMessage());
            return -1;
        }
    }

    public List<String> getStoredSources() {
        List<String> sources = new ArrayList<>();
        try {
            ResultSet rs = session.execute("SELECT source FROM crypto_ks.source_statistics");
            rs.forEach(row -> sources.add(row.getString("source")));
        } catch (Exception e) {
            log.error("Error fetching sources: {}", e.getMessage());
        }
        return sources;
    }

    public void saveSniperOrder(String symbol, Instant timeBucket, int priceLevel, String botId, double volume) {
        session.executeAsync(insertOrderStmt.bind(symbol, timeBucket, priceLevel, botId, volume, Instant.now()))
            .whenComplete((r, ex) -> {
                if (ex != null) log.error("Failed to save Sniper Order for bot {}: {}", botId, ex.getMessage());
            });
    }

    public String getOrderWinner(String symbol, Instant timeBucket, int priceLevel) {
        Row row = session.execute(selectOrderStmt.bind(symbol, timeBucket, priceLevel)).one();
        return row != null ? row.getString("bot_id") : null;
    }

    public Iterable<Row> getRecentOrders(String symbol, int limit) {
        List<Row> rows = new ArrayList<>();
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        // Sprawdzamy ostatnie 20 sekund (bucket po buckecie), bo klucz partycji zawiera czas
        for (int i = 0; i < 20; i++) {
            if (rows.size() >= limit) break;
            Instant bucket = now.minusSeconds(i);
            ResultSet rs = session.execute(selectBucketOrdersStmt.bind(symbol, bucket));
            rs.forEach(rows::add);
        }
        return rows;
    }

    public void close() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(1, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
        }
        flushCounts(); // Final flush to save remaining stats
    }
}