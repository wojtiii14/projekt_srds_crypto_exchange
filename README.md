# SRDS Crypto Arbitrage Monitor

System rozproszony klasy "Real-Time Analytics" do monitorowania rynków kryptowalut i wykrywania okazji arbitrażowych. Projekt demonstruje architekturę **High Throughput** (wysoka przepustowość) przy użyciu bazy **Apache Cassandra**.

---

## 🚀 Szybki Start

### 1. Wymagania
*   Zainstalowany **Docker Desktop** (lub Docker Engine + Compose).
*   Minimum **4-6 GB RAM** wolnej pamięci operacyjnej (uruchamiamy klaster bazy danych).

### 2. Uruchomienie Systemu
W katalogu głównym projektu wykonaj komendę:

```bash
docker-compose up -d
```

**Co się dzieje?**
*   Uruchamiają się 2 węzły Cassandry (może to potrwać ok. 60 sekund, aż baza będzie gotowa).
*   Startują serwisy pobierające dane (`ingester-binance`, `ingester-kraken`, `ingester-coinbase`).
*   Startuje serwer analityczny (`analyzer`).

### 3. Weryfikacja (Dashboard)
Otwórz w przeglądarce:
👉 **http://localhost:8080**

**Czego się spodziewać?**
*   **Wykres Arbitrażu:** Linie pokazujące różnice cenowe między giełdami dla par BTC/USDT i ETH/USDT.
*   **Statystyki Źródeł:** Słupki pokazujące ile danych spływa z każdej giełdy (Binance, Kraken, Coinbase).

---

## 🧪 Scenariusze Testowe

### A. Normalna Praca (Live Data)
Domyślnie system łączy się z prawdziwymi giełdami przez WebSocket.
*   **Obserwacja:** Wykresy powinny się aktualizować co 5 sekund.
*   **Cel:** Weryfikacja ciągłości pobierania danych i działania klastra przy standardowym obciążeniu.

### B. Stress Test (Test Obciążeniowy)
Symulacja ogromnego ruchu ("zalanie" bazy danych), aby sprawdzić wydajność zapisu asynchronicznego.

1.  **Uruchomienie generatora obciążenia:**
    ```bash
    docker-compose --profile stress up -d stress-test
    ```
2.  **Obserwacja:**
    *   Na Dashboardzie (http://localhost:8080) słupek **STRESS_GENERATOR** powinien gwałtownie rosnąć (tysiące zdarzeń na sekundę).
    *   System powinien nadal działać stabilnie (ewentualnie lekkie opóźnienia na wykresach).
3.  **Zatrzymanie testu:**
    ```bash
    docker-compose stop stress-test
    ```

### C. Sniper Battle (Symulacja Rynku)
Testowanie mechanizmu **Optimistic Concurrency Control** (Fire & Verify).

1.  **Konfiguracja:** W `docker-compose.yml` ustaw `BOT_COUNT` (np. 50).
2.  **Uruchomienie:**
    ```bash
    docker-compose up -d trader-bot-1
    ```
3.  **Obserwacja:**
    *   W logach (`docker-compose logs -f trader-bot-1`) zobaczysz setki prób zapisu.
    *   Większość botów zgłosi `CONFLICT` (przegrana w wyścigu LWW).
    *   Tylko jeden bot na dany poziom cenowy zgłosi `VERIFIED: I am the owner`.
    *   Na Dashboardzie w tabeli "Sniper Battle Log" zobaczysz zwycięzców poszczególnych slotów czasowych.

### C. Symulacja Rynku (Boty Handlujące)
*Opcjonalne - domyślnie wyłączone w `docker-compose.yml` dla oszczędności zasobów.*
Jeśli odkomentujesz sekcje `mock-exchange` i `trader-bot`, system uruchomi lokalną giełdę i autonomiczne boty zawierające transakcje.

---

## 🧹 Zatrzymywanie i Czyszczenie

Aby zatrzymać system i zwolnić zasoby:

1.  **Zatrzymanie kontenerów:**
    ```bash
    docker-compose down
    ```

2.  **Zatrzymanie z usunięciem danych (Pełne czyszczenie):**
    Jeśli chcesz usunąć bazę danych (wolumeny) i zacząć od zera:
    ```bash
    docker-compose down -v
    ```

---

## ⚙️ Architektura i Technologia

*   **Ingesters (Java):** Niezależne serwisy pobierające dane (WebSocket) i zapisujące je asynchronicznie do bazy.
*   **Storage (Cassandra):** Klaster NoSQL (2 węzły, RF=2). Zapewnia wysoką dostępność (AP w CAP).
*   **Analyzer (Java):** Serwis HTTP obliczający spread arbitrażowy: `(max_price - min_price) / max_price`.