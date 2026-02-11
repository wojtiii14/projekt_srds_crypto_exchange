package com.srds.project;

import com.datastax.oss.driver.api.core.ConsistencyLevel;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

public class CassandraConnector {
    private static final Logger log = LoggerFactory.getLogger(CassandraConnector.class);
    private CqlSession session;
    private ConsistencyLevel consistencyLevel;

    public void connect(String node, int port, String datacenter) {
        String clEnv = System.getenv("CASSANDRA_CONSISTENCY");
        this.consistencyLevel = DefaultConsistencyLevel.ONE;
        if (clEnv != null) {
            try {
                this.consistencyLevel = DefaultConsistencyLevel.valueOf(clEnv.toUpperCase());
            } catch (IllegalArgumentException e) {
                log.warn("Invalid CASSANDRA_CONSISTENCY value '{}'. Defaulting to ONE.", clEnv);
            }
        }
        log.info("Using Cassandra Consistency Level: {}", this.consistencyLevel);

        DriverConfigLoader loader = DriverConfigLoader.programmaticBuilder()
            .withString(com.datastax.oss.driver.api.core.config.DefaultDriverOption.REQUEST_CONSISTENCY, this.consistencyLevel.name())
            .build();

        int maxRetries = 30;
        int retryDelayMs = 2000;

        for (int i = 0; i < maxRetries; i++) {
            try {
                log.info("Attempting to connect to Cassandra ({}/{})...", i + 1, maxRetries);
                session = CqlSession.builder()
                        .addContactPoint(new InetSocketAddress(node, port))
                        .withLocalDatacenter(datacenter)
                        .withConfigLoader(loader)
                        .build();
                
                log.info("Connected to cluster: {}", session.getMetadata().getClusterName());
                return; // Success
            } catch (Exception e) {
                log.warn("Connection failed (Cassandra might be starting up): {}", e.getMessage());
                try { Thread.sleep(retryDelayMs); } catch (InterruptedException ignored) {}
            }
        }
        throw new RuntimeException("Could not connect to Cassandra after " + maxRetries + " attempts");
    }

    public CqlSession getSession() {
        return this.session;
    }

    public ConsistencyLevel getConsistencyLevel() {
        return this.consistencyLevel;
    }

    public void close() {
        if (session != null) {
            session.close();
        }
    }

    public void createSchema() {
        try (InputStream inputStream = getClass().getClassLoader().getResourceAsStream("schema.cql")) {
            if (inputStream == null) {
                throw new RuntimeException("schema.cql not found in resources!");
            }
            String content = new String(inputStream.readAllBytes(), StandardCharsets.UTF_8);
            String[] commands = content.split(";");
            
            for (String cmd : commands) {
                String trimmed = cmd.trim();
                if (!trimmed.isEmpty()) {
                    log.info("Executing CQL: {}...", trimmed.substring(0, Math.min(trimmed.length(), 50)));
                    session.execute(trimmed);
                }
            }
            log.info("Schema initialized successfully.");
            
        } catch (Exception e) {
            log.error("Failed to initialize schema", e);
        }
    }
}