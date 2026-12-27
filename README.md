# Bet Settlement Service

The service validates sports event outcomes and publishes them to Kafka. Bet matching and settlement are not implemented yet.

## Run with Docker

Use Docker Engine 25 or newer with Linux containers and Docker Compose 2.20.2 or newer. Ports 8080, 8081 and 9092 must be free.

```sh
docker compose up --build -d --wait
docker compose ps
```

The application listens on `localhost:8080`, Kafka on `localhost:9092` and the RocketMQ gRPC proxy on `localhost:8081`. Stop the stack and remove its local data with `docker compose down -v`.

## Publish an outcome

```sh
curl -i http://localhost:8080/event-outcomes \
  -H 'Content-Type: application/json' \
  -d '{"eventId":"E1","eventName":"Real Madrid vs Barcelona","eventWinnerId":"REAL"}'
```

In PowerShell:

```powershell
Invoke-WebRequest -UseBasicParsing -Method Post -Uri http://localhost:8080/event-outcomes -ContentType 'application/json' -Body '{"eventId":"E1","eventName":"Real Madrid vs Barcelona","eventWinnerId":"REAL"}'
```

- `202 Accepted`: Kafka acknowledged the JSON record on `event-outcomes`, keyed by `eventId`. This does not mean any bets have been settled.
- `400 Bad Request`: malformed JSON or invalid fields. All three fields are required. `eventId` and `eventWinnerId` must be 1 to 128 characters long and contain only ASCII letters, digits, `_` and `-`. `eventName` must be nonblank, at most 256 characters long, and may contain Unicode. The ID format is a design choice of this API, not an assignment requirement.
- `503 Service Unavailable`: publication was not confirmed. A timeout does not rule out delivery, so retrying can publish a duplicate.

To inspect records from the beginning of the topic, run the following command and stop it with Ctrl+C:

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic event-outcomes --from-beginning --formatter-property print.key=true
```

## Run the application locally

With JDK 25 and Docker, start only the infrastructure, then run the application from your IDE or the Maven Wrapper. Stop the full stack first if it is running.

```sh
docker compose up -d --wait kafka proxy
./mvnw spring-boot:run
```

In PowerShell, use `.\mvnw.cmd` instead of `./mvnw`. To inspect H2 locally, pass `--spring.h2.console.enabled=true` as a program argument in the IDE. Open `http://localhost:8080/h2-console/` and connect to `jdbc:h2:mem:bets` as `sa` with a blank password. The database resets when the application stops.

## Build and test

Run `./mvnw verify` (PowerShell: `.\mvnw.cmd verify`) with JDK 25. The tests check the H2 connection and exercise the HTTP API with a mocked Kafka client. They do not require Docker.
