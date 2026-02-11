package com.srds.project;

import java.net.URI;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class Main {
    private static final Logger log = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) {
        String mode = args.length > 0 ? args[0] : "ingest-binance";
        log.info("Starting Crypto Node in mode: {}", mode);

        CassandraConnector connector = new CassandraConnector();
        AtomicReference<MarketDataRepository> repoRef = new AtomicReference<>();
        AtomicReference<Runnable> serviceShutdown = new AtomicReference<>();

        // FIX: Rejestrujemy Shutdown Hook. Sesja zostanie zamknięta TYLKO przy wyłączaniu aplikacji.
        // Wcześniej zamykała się w bloku 'finally' natychmiast po starcie wątków WebSocket.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            if (serviceShutdown.get() != null) {
                try {
                    serviceShutdown.get().run();
                } catch (Exception e) {
                    log.error("Error stopping service", e);
                }
            }
            if (repoRef.get() != null) {
                repoRef.get().close(); // Flush stats before closing connection
            }
            if (connector != null) {
                connector.close();
            }
        }));

        try {
            // --- Konfiguracja z zmiennych środowiskowych ---
            String contactPoint = getEnv("CASSANDRA_CONTACT_POINT", "cassandra-1");
            int cassandraPort = getEnv("CASSANDRA_PORT", 9042);
            String datacenter = getEnv("CASSANDRA_DATACENTER", "datacenter1");

            String symbolsEnv = getEnv("SYMBOLS", "BTCUSDT,ETHUSDT");
            List<String> symbols = Arrays.asList(symbolsEnv.split(","));

            String binanceUrl = getEnv("BINANCE_URL", "wss://stream.binance.com:9443/stream?streams=");
            String krakenUrl = getEnv("KRAKEN_URL", "wss://ws.kraken.com");
            String coinbaseUrl = getEnv("COINBASE_URL", "wss://ws-feed.exchange.coinbase.com");

            int arbitragePort = getEnv("ARBITRAGE_PORT", 8080);
            int mockExchangePort = getEnv("MOCK_EXCHANGE_PORT", 8887);

            // 1. Connect to Cassandra
            connector.connect(contactPoint, cassandraPort, datacenter);

            // 2. Initialize Schema
            connector.createSchema();

            // 3. Setup Repository
            MarketDataRepository repository = new MarketDataRepository(connector.getSession());
            repoRef.set(repository);

            // Używamy Switch Expression (Java 17+) dla czytelności
            switch (mode) {
                case "ingest-binance" -> {
                    String streams = symbols.stream().map(s -> s.toLowerCase() + "@trade").collect(Collectors.joining("/"));
                    new BinanceStreamClient(new URI(binanceUrl + streams), repository).connectBlocking();
                }
                case "ingest-kraken" -> new KrakenStreamClient(new URI(krakenUrl), repository).connectBlocking();
                case "ingest-coinbase" -> new CoinbaseStreamClient(new URI(coinbaseUrl), repository).connectBlocking();
                case "analyze" -> {
                    ArbitrageService service = new ArbitrageService(repository, symbols, arbitragePort);
                    service.start();
                    serviceShutdown.set(service::stop);
                }
                case "stress-test" -> runStressTest(repository);
                case "mock-exchange" -> {
                    MockExchange exchange = new MockExchange(mockExchangePort, repository);
                    exchange.start();
                    serviceShutdown.set(exchange::terminate);
                    log.info(">>> Mock Exchange started on port {}", mockExchangePort);
                }
                case "trader-bot" -> {
                    // --- SNIPER BOT CLUSTER ---
                    String exchangeUrl = getEnv("EXCHANGE_URL", "ws://localhost:" + mockExchangePort);
                    int botCount = getEnv("BOT_COUNT", 50);
                    String targetSymbol = getEnv("BOT_SYMBOL", "BTCUSDT");
                    double startPrice = getEnv("START_PRICE", 90000.0);
                    
                    BotClusterManager botManager = new BotClusterManager(exchangeUrl, botCount, targetSymbol, startPrice, repository);
                    botManager.start();
                    serviceShutdown.set(botManager::stop);
                }
                case "ingest-mock" -> {
                    String url = getEnv("EXCHANGE_URL", "ws://localhost:" + mockExchangePort);
                    
                    // FIX: Pętla ponawiania połączenia dla Ingestera (tak samo jak dla Botów).
                    // Bez tego, jeśli Ingester wstanie przed Mockiem, kończy pracę i wisi jako "zombie".
                    while (true) {
                        try {
                            log.info("Connecting Ingester to Mock Exchange at {}...", url);
                            MockStreamClient client = new MockStreamClient(new URI(url), repository);
                            if (client.connectBlocking()) {
                                log.info("Ingester connected to Mock Exchange!");
                                break; // Sukces - wychodzimy z pętli retry
                            }
                            log.warn("Ingest connection failed. Retrying in 3s...");
                        } catch (Exception e) {
                            log.error("Ingest connection error: {}. Retrying in 3s...", e.getMessage());
                        }
                        Thread.sleep(3000);
                    }
                }
                default -> log.error("Unknown mode: {}", mode);
            }

        } catch (Exception e) {
            log.error("An exception occurred in main:", e);
            System.exit(1); // Krytyczny błąd startu - zamykamy kontener
        }
        // Join threads to keep the application running in modes that spawn threads
        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            log.error("Main thread interrupted", e);
            Thread.currentThread().interrupt();
        }
    }

    private static void runStressTest(MarketDataRepository repository) {
        log.info(">>> STARTING STRESS TEST (Generating high load)...");
        int threads = getEnv("STRESS_THREADS", 10);
        ExecutorService executor = Executors.newFixedThreadPool(threads);

        for (int i = 0; i < threads; i++) {
            executor.submit(() -> {
                while (true) {
                    try {
                        String symbol = ThreadLocalRandom.current().nextBoolean() ? "BTCUSDT" : "ETHUSDT";
                        double basePrice = "BTCUSDT".equals(symbol) ? 76000.0 : 3000.0;
                        double price = basePrice + (ThreadLocalRandom.current().nextDouble() * 2000) - 1000;
                        double quantity = 0.01 + (ThreadLocalRandom.current().nextDouble() * 5.0);
                        repository.saveTick(symbol, price, quantity, "STRESS_GENERATOR");
                        repository.incrementTickCount("STRESS_GENERATOR", 1);
                        Thread.sleep(1);
                    } catch (Exception e) {
                        log.error("Error in stress test thread", e);
                    }
                }
            });
        }
        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            log.error("Stress test interrupted", e);
            Thread.currentThread().interrupt();
        }
    }

    private static String getEnv(String name, String defaultValue) {
        String value = System.getenv(name);
        return value != null ? value : defaultValue;
    }

    private static double getEnv(String name, double defaultValue) {
        String value = System.getenv(name);
        if (value != null) {
            try {
                return Double.parseDouble(value);
            } catch (NumberFormatException e) {
                log.warn("Invalid value for {}: {}. Using default {}", name, value, defaultValue);
            }
        }
        return defaultValue;
    }

    private static int getEnv(String name, int defaultValue) {
        String value = System.getenv(name);
        if (value != null) {
            try {
                return Integer.parseInt(value);
            } catch (NumberFormatException e) {
                log.warn("Invalid value for {}: {}. Using default {}", name, value, defaultValue);
            }
        }
        return defaultValue;
    }
}