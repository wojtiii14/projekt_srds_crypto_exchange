# Etap 1: Budowanie (Build Stage)
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /app
COPY pom.xml .
# Pobierz zależności (cache'owanie warstwy)
RUN mvn dependency:go-offline
COPY src ./src
# Zbuduj aplikację bez uruchamiania testów
RUN mvn clean package -DskipTests

# Etap 2: Uruchomienie (Runtime Stage)
# Używamy bardzo lekkiego obrazu JRE (Java Runtime Environment)
FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
COPY --from=build /app/target/crypto-analyzer-1.0-SNAPSHOT.jar app.jar

# Zmienne środowiskowe dla optymalizacji RAM JVM w kontenerze
ENV JAVA_TOOL_OPTIONS="-Xmx256m -Xms128m"

ENTRYPOINT ["java", "-jar", "app.jar"]