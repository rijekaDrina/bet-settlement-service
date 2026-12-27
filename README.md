# Bet Settlement Service

Development setup for a sports betting settlement service. The Spring Boot application starts with an in-memory H2 database. Kafka and RocketMQ run alongside it. HTTP endpoints and message handlers are not implemented yet.

## Run with Docker

Use Docker Engine 25 or newer with Linux containers and Docker Compose 2.20.2 or newer. Ports 8080, 8081 and 9092 must be free.

```sh
docker compose up --build -d --wait
docker compose ps
```

The application listens on `localhost:8080`. A request to `/` returns 404 at this stage. Kafka is available at `localhost:9092` and the RocketMQ gRPC proxy at `localhost:8081`.

Stop the stack and remove its local data with `docker compose down -v`.

## Run the application locally

With JDK 25 and Docker, start only the infrastructure, then run the application from your IDE or the Maven Wrapper. Stop the full stack first if it is running.

```sh
docker compose up -d --wait kafka proxy
./mvnw spring-boot:run
```

In PowerShell, use `.\mvnw.cmd` instead of `./mvnw`. To inspect H2 locally, pass `--spring.h2.console.enabled=true` as a program argument in the IDE. Open `http://localhost:8080/h2-console/` and connect to `jdbc:h2:mem:bets` as `sa` with a blank password. The database resets when the application stops.

## Build and test

Run `./mvnw verify` (PowerShell: `.\mvnw.cmd verify`) with JDK 25. The smoke test starts the application context and checks the database connection. It does not require Docker.
