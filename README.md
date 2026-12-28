# Bet Settlement Service

A Java 25 and Spring Boot 4 service that settles match-winner bets. One match result goes to Kafka. Each eligible bet gets its own RocketMQ command.

```text
POST /event-outcomes → Kafka: event-outcomes → find pending MATCH_WINNER bets in H2
                                                         ↓ one command per bet
GET /bets            ← H2: WON or LOST       ← RocketMQ: bet-settlements
```

## Run with Docker

Use Docker Engine 25+ with Linux containers and Docker Compose 2.20.2+. Ports 8080, 8081 and 9092 must be free. Docker builds the application, so you don't need a local JDK.

```sh
docker compose up --build -d --wait
docker compose ps -a
```

The `rocketmq-init` container creates the RocketMQ topic and consumer group, then exits with code 0. The other five services keep running.

Check the four seeded bets. All should be `PENDING`:

```sh
curl -sS http://localhost:8080/bets
```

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

Run [GET /bets](http://localhost:8080/bets) again after a few seconds. `eventWinnerId` is the actual winner; `selectedWinnerId` is the player's pick.

| Bet | Event | Market | Selection | Status |
| --- | --- | --- | --- | --- |
| B1 | E1 | MATCH_WINNER | REAL | WON |
| B2 | E1 | MATCH_WINNER | BARCA | LOST |
| B3 | E2 | MATCH_WINNER | ARSENAL | PENDING |
| B4 | E1 | MOST_CORNERS | BARCA | PENDING |

B3 belongs to another event. B4 depends on corner counts, not the match winner.

## Check replay and reset the demo

Repeat the same POST, then try it with `eventId` changed to `E99`. Both requests should return `202`. Run `GET /bets` again: the four rows should still match the table. The first event has no eligible bets left; the second has none in the seed data.

To start fresh, stop the stack and remove its volumes before running the startup command again. Restarting only the application resets H2 but not the broker offsets.

```sh
docker compose down -v
```

## Project structure

- `outcome` validates HTTP requests and publishes the result to Kafka (`event-outcomes`), keyed by `eventId`.
- `settlement` reads Kafka results, sends one RocketMQ command per eligible bet (`bet-settlements`) and consumes those commands.
- `bet` compares the player's `selectedWinnerId` with the actual `eventWinnerId`, updates H2 and serves `GET /bets`.

## Design decisions and limits

- **One final result per event.** IDs are case-sensitive. The sender must supply a valid winner for the event; the service has no participant catalogue. Corrections, conflicting results and payouts are out of scope.
- **Duplicate delivery.** A retry can send the same command twice. The database update checks the bet ID, event ID, `MATCH_WINNER` market and `PENDING` status together. Only the first update can change the bet.
- **Retries.** If a database lookup or RocketMQ send fails, the Kafka listener retries the outcome after 1, 2 and 4 seconds. Each attempt looks up pending bets again. Later records in the partition wait.
- **Dead letters.** Invalid records go straight to `event-outcomes-dlt`. If retries run out, the original outcome goes there too. The listener waits for Kafka to confirm the dead-letter write before moving on. Replay is manual: fix the cause and POST the valid outcome again.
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
