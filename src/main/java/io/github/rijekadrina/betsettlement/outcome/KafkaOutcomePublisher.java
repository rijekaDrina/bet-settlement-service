package io.github.rijekadrina.betsettlement.outcome;

import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
class KafkaOutcomePublisher implements OutcomePublisher {

	private static final Logger log = LoggerFactory.getLogger(KafkaOutcomePublisher.class);
	private static final String TOPIC = "event-outcomes";

	private final KafkaTemplate<String, String> kafka;
	private final JsonMapper json;
	private final Duration ackTimeout;

	KafkaOutcomePublisher(KafkaTemplate<String, String> kafka, JsonMapper json,
			@Value("${app.kafka.ack-timeout:5s}") Duration ackTimeout) {
		this.kafka = kafka;
		this.json = json;
		this.ackTimeout = ackTimeout;
	}

	@Override
	public boolean publishAndAwaitAck(EventOutcome outcome) {
		String payload = json.writeValueAsString(outcome);
		try {
			kafka.send(TOPIC, outcome.eventId(), payload).get(ackTimeout.toMillis(), TimeUnit.MILLISECONDS);
			return true;
		}
		catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
			return false;
		}
		catch (ExecutionException | TimeoutException | org.apache.kafka.common.KafkaException
				| org.springframework.kafka.KafkaException ex) {
			log.warn("Kafka publication not confirmed for topic {}: {}", TOPIC, ex.toString());
			return false;
		}
	}
}
