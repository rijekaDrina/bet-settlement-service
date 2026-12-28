# Bet Settlement Service

A Java 25 and Spring Boot 4 service that turns one match result into one settlement command per eligible bet.

```text
POST /event-outcomes → Kafka: event-outcomes → find pending MATCH_WINNER bets in H2
                                                         ↓
GET /bets            ← H2: WON or LOST       ← RocketMQ: bet-settlements
```

## Run with Docker

Use Docker Engine 25+ with Linux containers and Compose 2.20.2+. Free ports 8080, 8081 and 9092. Docker builds the app; no local JDK is needed.

```sh
docker compose up --build -d --wait
curl -sS http://localhost:8080/bets
```

All four bets start as `PENDING`. The `rocketmq-init` container exits after creating the topic and consumer group.

## Settle a match

```sh
curl -i http://localhost:8080/event-outcomes \
  -H 'Content-Type: application/json' \
  -d '{"eventId":"E1","eventName":"Real Madrid vs Barcelona","eventWinnerId":"REAL"}'
```

`202 Accepted` means Kafka acknowledged the result. Settlement is asynchronous. Check [GET /bets](http://localhost:8080/bets) again after a few seconds:

| Bet | Event | Market | Player's pick | Status |
| --- | --- | --- | --- | --- |
| B1 | E1 | MATCH_WINNER | REAL | WON |
| B2 | E1 | MATCH_WINNER | BARCA | LOST |
| B3 | E2 | MATCH_WINNER | ARSENAL | PENDING |
| B4 | E1 | MOST_CORNERS | BARCA | PENDING |

B3 is for a different match. B4 stays pending because the match result says nothing about corners. Repeat the POST: the table should stay the same.

For a clean run, use `docker compose down -v` before starting again. Restarting just the app clears H2 but leaves the broker offsets intact.

## Settlement and recovery

- `selectedWinnerId` is the player's pick. `eventWinnerId` is the actual winner. IDs are case-sensitive. The service assumes one valid final result per event and does not handle corrections or payouts.
- All three fields are required. IDs must match `[A-Za-z0-9_-]{1,128}` and the event name must be nonblank and at most 256 characters. Invalid requests return `400`.
- `503` means the API could not confirm publication to Kafka. The result may still arrive. A retry can produce duplicate commands, but the database only updates matching `PENDING` bets.
- If a bet lookup or RocketMQ send fails, the Kafka listener retries after 1, 2 and 4 seconds. Each attempt selects only bets still pending. Later records in that partition wait.
- After the last failure, Kafka must confirm the write to `event-outcomes-dlt` before processing moves on. Malformed outcomes go there directly. To replay, fix the cause and POST the valid result again.

## Local development and tests

With JDK 25, stop the full stack and run just the brokers in Docker:

```sh
docker compose up -d --wait kafka proxy
./mvnw spring-boot:run
```

- `./mvnw verify` runs the API, messaging and database tests without Docker.
- `./mvnw -Dtest=SettlementIT test` starts a separate Compose stack, posts the example, checks all four bets and tears the stack down. Free the three ports first.
