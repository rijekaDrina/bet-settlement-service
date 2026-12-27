package io.github.rijekadrina.betsettlement.settlement;

import java.util.Set;

import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import org.springframework.kafka.annotation.KafkaListener;
import tools.jackson.databind.json.JsonMapper;

import io.github.rijekadrina.betsettlement.bet.BetRepository;
import io.github.rijekadrina.betsettlement.outcome.EventOutcome;

class KafkaOutcomeListener {

	private final JsonMapper json;
	private final Validator validator;
	private final BetRepository bets;
	private final SettlementPublisher publisher;

	KafkaOutcomeListener(JsonMapper json, Validator validator, BetRepository bets, SettlementPublisher publisher) {
		this.json = json;
		this.validator = validator;
		this.bets = bets;
		this.publisher = publisher;
	}

	@KafkaListener(topics = "event-outcomes", groupId = "bet-settlement-trigger")
	void onOutcome(String payload) {
		var outcome = json.readValue(payload, EventOutcome.class);
		if (outcome == null) {
			throw new ConstraintViolationException("Outcome must not be null", Set.of());
		}
		var violations = validator.validate(outcome);
		if (!violations.isEmpty()) {
			throw new ConstraintViolationException(violations);
		}

		for (String betId : bets.pendingMatchWinnerIds(outcome.eventId())) {
			publisher.publish(new SettleBetCommand(betId, outcome.eventId(), outcome.eventWinnerId()));
		}
	}
}
