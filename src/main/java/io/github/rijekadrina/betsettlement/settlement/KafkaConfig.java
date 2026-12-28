package io.github.rijekadrina.betsettlement.settlement;

import java.time.Duration;

import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.util.backoff.ExponentialBackOff;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import io.github.rijekadrina.betsettlement.bet.BetRepository;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "app.messaging.enabled", matchIfMissing = true)
class KafkaConfig {

	private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);
	private static final String DLT = "event-outcomes-dlt";

	@Bean
	KafkaOutcomeListener outcomeListener(JsonMapper json, Validator validator, BetRepository bets,
			SettlementPublisher publisher) {
		return new KafkaOutcomeListener(json, validator, bets, publisher);
	}

	@Bean
	DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> kafka,
			@Value("${app.kafka.retry-delay:1s}") Duration retryDelay) {
		var recoverer = new DeadLetterPublishingRecoverer(kafka, (record, failure) -> {
			log.warn("Routing Kafka record {} to {}", KafkaUtils.format(record), DLT);
			return new TopicPartition(DLT, -1);
		});
		recoverer.setFailIfSendResultIsError(true);

		var backoff = new ExponentialBackOff(retryDelay.toMillis(), 2.0);
		backoff.setMaxAttempts(3);
		var handler = new DefaultErrorHandler(recoverer, backoff);
		handler.setResetStateOnExceptionChange(false);
		handler.addNotRetryableExceptions(JacksonException.class, ConstraintViolationException.class);
		return handler;
	}
}
