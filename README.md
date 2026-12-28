# Bet Settlement Service

A Java 25 and Spring Boot 4 application that settles sports bets using Kafka, RocketMQ and an in-memory H2 database.

## Run with Docker

Use Docker Engine 25+ with Linux containers and Docker Compose 2.20.2+. Ports 8080, 8081 and 9092 must be free. Docker builds the application, so you don't need a local JDK.

```sh
docker compose up --build -d --wait
docker compose ps -a
```

The `rocketmq-init` container creates the RocketMQ topic and consumer group, then exits with code 0. The other five services keep running.

Open [GET /bets](http://localhost:8080/bets). All four bets start as `PENDING`.

## Publish a result

```sh
curl -i http://localhost:8080/event-outcomes \
  -H 'Content-Type: application/json' \
  -d '{"eventId":"E1","eventName":"Real Madrid vs Barcelona","eventWinnerId":"REAL"}'
```

PowerShell:

```powershell
Invoke-WebRequest -UseBasicParsing -Method Post -Uri http://localhost:8080/event-outcomes -ContentType 'application/json' -Body '{"eventId":"E1","eventName":"Real Madrid vs Barcelona","eventWinnerId":"REAL"}'
```

- `202 Accepted`: Kafka acknowledged the result. Settlement happens asynchronously.
- `400 Bad Request`: check the JSON and all three required fields. IDs must contain 1–128 characters: ASCII letters, digits, `_` or `-`. The event name must be nonblank and at most 256 characters long.
- `503 Service Unavailable`: the application could not confirm publication. The result may still arrive, so retrying can produce a duplicate.

For `400` and `503`, see `detail` in the `application/problem+json` response.

Refresh [GET /bets](http://localhost:8080/bets) after a few seconds:

| Bet | Event | Market | Selection | Status |
| --- | --- | --- | --- | --- |
| B1 | E1 | MATCH_WINNER | REAL | WON |
| B2 | E1 | MATCH_WINNER | BARCA | LOST |
| B3 | E2 | MATCH_WINNER | ARSENAL | PENDING |
| B4 | E1 | MOST_CORNERS | BARCA | PENDING |

B3 belongs to another event. B4 depends on corner counts, not the match winner.

H2 resets when the application stops, but broker data can persist. To start fresh, run `docker compose down -v` before starting the stack again.

## Project structure

- `outcome` validates HTTP requests and publishes the result to Kafka (`event-outcomes`), keyed by `eventId`.
- `settlement` reads Kafka results, sends one RocketMQ command per eligible bet (`bet-settlements`) and consumes those commands.
- `bet` compares the player's `selectedWinnerId` with the actual `eventWinnerId`, updates H2 and serves `GET /bets`.

## Design decisions and limits

- **One final result per event.** The service assumes a single winner. It does not resolve conflicting results or corrections. It records wins and losses, not payouts.
- **Duplicate delivery.** A conditional update changes only a pending match-winner bet for the same event. Concurrent deliveries cannot overwrite a settled bet.
- **Failed sends.** If a send to RocketMQ fails, the Kafka listener waits two seconds before retrying the outcome without committing its offset. Later records in that partition wait. Retries can repeat earlier commands. Invalid Kafka records are logged and skipped. Other errors can cause a record to be skipped after limited retries.
- **Local development.** A separate RocketMQ proxy lets the application connect from Docker or the host without changing broker addresses.

## Local development and tests

With JDK 25, use `./mvnw` or `.\mvnw.cmd` in PowerShell. Stop the full stack before running the application locally.

```sh
docker compose up -d --wait kafka proxy
./mvnw spring-boot:run
```

- `./mvnw verify` runs the API, messaging and database tests without Docker.
- `./mvnw -Dtest=SettlementIT test` builds a separate Compose stack, posts the example once, checks all four bets and removes the stack. Free the three ports first. CI runs both commands.

If interrupted, find the test's `settlement-it-...` project with `docker compose ls -a`. From the repository root, run `docker compose -p <project> down -v --rmi local` with that exact name.
