package io.github.rijekadrina.betsettlement.settlement;

import jakarta.validation.Valid;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import io.github.rijekadrina.betsettlement.bet.BetRepository;
import io.github.rijekadrina.betsettlement.outcome.EventOutcome;

@Component
@ConditionalOnProperty(name = "app.messaging.enabled", matchIfMissing = true)
class KafkaOutcomeListener {

	private final BetRepository bets;
	private final SettlementPublisher publisher;

	KafkaOutcomeListener(BetRepository bets, SettlementPublisher publisher) {
		this.bets = bets;
		this.publisher = publisher;
	}

	@KafkaListener(topics = "event-outcomes", groupId = "bet-settlement-trigger")
	void onOutcome(@Payload @Valid EventOutcome outcome) {
		for (String betId : bets.pendingMatchWinnerIds(outcome.eventId())) {
			publisher.publish(new SettleBetCommand(betId, outcome.eventId(), outcome.eventWinnerId()));
		}
	}
}
