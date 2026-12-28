# Bet Settlement Service

This Java 25 and Spring Boot 4 service accepts match results over HTTP and settles pending bets on the match winner.

```text
POST /event-outcomes → Kafka: event-outcomes → find pending MATCH_WINNER bets in H2
                                                         ↓
GET /bets            ← H2: WON or LOST       ← RocketMQ: bet-settlements
```

## Run with Docker

You need Docker Engine 25+ with Linux containers and Compose 2.20.2+. Ports 8080, 8081 and 9092 must be available. Docker builds the app, so you don't need a local JDK. The examples use Bash (Git Bash or WSL on Windows).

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

To start over, run `docker compose down -v` and start the stack again. Restarting only the app resets H2 but not the broker offsets, so POST the result again.

## Code structure

- `outcome` validates the request and publishes the result to Kafka, keyed by `eventId`.
- `settlement` finds pending match-winner bets, sends one RocketMQ command per bet and consumes the commands.
- `bet` compares the player's pick with the actual winner, updates H2 and serves `GET /bets`.

The bet's “Event Winner ID” is stored as `selectedWinnerId` to distinguish it from `eventWinnerId`, the actual winner in the result.

## Rules and limits

- Only `MATCH_WINNER` bets are settled. The service assumes one final result per event. Corrections and payouts are out of scope.
- All three request fields are required. IDs are case-sensitive and must match `[A-Za-z0-9_-]{1,128}`. The event name must be nonblank and at most 256 characters. Invalid requests return `400`.
- `503` means the API could not confirm publication to Kafka. The result may still arrive. Retrying is safe because the database only updates matching `PENDING` bets.

## Recovery

If a bet lookup or RocketMQ send fails, the Kafka listener retries after 1, 2, 4, 8 and 16 seconds. The RocketMQ producer does not retry separately. Later results in the same partition wait for up to 31 seconds of backoff plus processing time.

After the last failure, the listener sends the original result to the dead-letter topic `event-outcomes-dlt` and waits for Kafka to confirm the write. Invalid Kafka messages go there without retries. To inspect the topic:

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic event-outcomes-dlt --from-beginning --timeout-ms 5000
```

There is no automatic replay. Fix the cause and POST the valid result again. Only bets still pending will be processed.

## Local development and tests

To run the app on the host, install JDK 25. Stop the full stack with `docker compose down`, then start only the brokers:

```sh
docker compose up -d --wait kafka proxy
./mvnw spring-boot:run
```

- `./mvnw verify` runs the API, messaging and database tests without Docker.
- `./mvnw -Dtest=SettlementIT test` starts a separate Compose stack, posts the example, checks all four bets and tears the stack down. Free the three ports first.
