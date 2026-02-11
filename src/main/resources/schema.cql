CREATE KEYSPACE IF NOT EXISTS crypto_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2};

CREATE TABLE IF NOT EXISTS crypto_ks.messages (
    id uuid PRIMARY KEY,
    message text
);

CREATE TABLE IF NOT EXISTS crypto_ks.market_data (
    symbol text,
    timestamp timestamp,
    price double,
    quantity double,
    source text,
    PRIMARY KEY (symbol, timestamp)
) WITH CLUSTERING ORDER BY (timestamp DESC)
  AND default_time_to_live = 3600;

CREATE TABLE IF NOT EXISTS crypto_ks.source_statistics (
    source text PRIMARY KEY,
    total_ticks counter
);

-- Tabela do symulacji "Sniper" (Time Bucketing + LWW)
CREATE TABLE IF NOT EXISTS crypto_ks.orders (
    symbol text,
    time_bucket timestamp,    -- np. 12:00:01
    price_level int,
    bot_id text,
    volume double,
    created_at timestamp,
    PRIMARY KEY ((symbol, time_bucket), price_level)
);