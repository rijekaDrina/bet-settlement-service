# Bet Settlement Service

The service publishes sports results to Kafka (`event-outcomes`). A Kafka listener finds pending match-winner bets for the event and sends one command per bet to RocketMQ (`bet-settlements`). A RocketMQ consumer compares each selection with the winner and updates the bet in H2.

## Run with Docker

Use Docker Engine 25 or newer with Linux containers and Docker Compose 2.20.2 or newer. Ports 8080, 8081 and 9092 must be free.

```sh
docker compose up --build -d --wait
docker compose ps
```

The application listens on `localhost:8080`, Kafka on `localhost:9092` and the RocketMQ gRPC proxy on `localhost:8081`. The `rocketmq-init` container creates the topic and consumer group, then exits with code 0.

Open [GET /bets](http://localhost:8080/bets) to see the four initial bets. All start as `PENDING`.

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
- `400 Bad Request`: malformed JSON or invalid fields. All three fields are required. `eventId` and `eventWinnerId` must be 1 to 128 characters long and contain only ASCII letters, digits, `_` and `-`. `eventName` must be nonblank, at most 256 characters long, and may contain Unicode.
- `503 Service Unavailable`: publication was not confirmed. A timeout does not rule out delivery, so retrying can publish a duplicate.

The API returns `application/problem+json` for these `400` and `503` responses. The `detail` field describes the problem.

## Check settlement

Refresh [GET /bets](http://localhost:8080/bets) after a few seconds. For the example above, expect:

| Bet | Event | Market | Selection | Status |
| --- | --- | --- | --- | --- |
| B1 | E1 | MATCH_WINNER | REAL | WON |
| B2 | E1 | MATCH_WINNER | BARCA | LOST |
| B3 | E2 | MATCH_WINNER | ARSENAL | PENDING |
| B4 | E1 | MOST_CORNERS | BARCA | PENDING |

`selectedWinnerId` is the player's pick; `eventWinnerId` is the actual winner of the event. B3 belongs to another event. A match result cannot determine who won the most corners, so B4 stays pending. The service records wins and losses, not payouts.

The demo assumes one final result per event. A conditional database update prevents a second delivery from changing a settled bet. Conflicting results and corrections are not supported. H2 resets when the app stops, but broker data can outlive it. To start fresh, run `docker compose down -v` before starting the stack again.

If a command cannot be published to RocketMQ, the Kafka listener keeps retrying the outcome, with a 2-second pause between attempts, and does not commit its offset. Later outcomes in the same partition wait, and a retry can send duplicate commands. Invalid records are logged and skipped. Other unexpected errors are skipped after a limited number of retries, so delivery is not guaranteed in every case.

To inspect Kafka records from the beginning of the topic, run the following command and stop it with Ctrl+C:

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

Run `./mvnw verify` (PowerShell: `.\mvnw.cmd verify`) with JDK 25. These tests cover the HTTP API, message handling, retries and concurrent settlement without Docker.

To run the end-to-end test used in CI, free ports 8080, 8081 and 9092 and run `./mvnw -Dtest=SettlementIT test` (PowerShell: `.\mvnw.cmd -Dtest=SettlementIT test`). It builds and starts a separate Compose stack, publishes the example outcome once, checks all four bets via `GET /bets` and removes the stack.

If the test is interrupted, run `docker compose ls -a` to find its `settlement-it-...` project. From the repository root, run `docker compose -p <project> down -v --rmi local` with that exact project name.
