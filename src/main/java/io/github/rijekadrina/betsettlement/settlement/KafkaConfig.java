package io.github.rijekadrina.betsettlement.settlement;

import java.time.Duration;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.annotation.KafkaListenerConfigurer;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.kafka.support.converter.StringJacksonJsonMessageConverter;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.validation.beanvalidation.LocalValidatorFactoryBean;
import tools.jackson.databind.json.JsonMapper;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "app.messaging.enabled", matchIfMissing = true)
class KafkaConfig {

	private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);

	@Bean
	KafkaAdmin.NewTopics kafkaTopics() {
		return new KafkaAdmin.NewTopics(TopicBuilder.name("event-outcomes").build(),
				TopicBuilder.name("event-outcomes-dlt").build());
	}

	@Bean
	StringJacksonJsonMessageConverter kafkaJsonConverter(JsonMapper json) {
		return new StringJacksonJsonMessageConverter(json);
	}

	@Bean
	KafkaListenerConfigurer kafkaPayloadValidation(LocalValidatorFactoryBean validator) {
		return registrar -> registrar.setValidator(validator);
	}

	@Bean
	DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> kafka,
			@Value("${app.kafka.retry-delay:1s}") Duration retryDelay) {
		var backoff = new ExponentialBackOff(retryDelay.toMillis(), 2.0);
		// Five retries give a restarting broker 31 seconds of backoff before manual replay.
		backoff.setMaxAttempts(5);
		var handler = new DefaultErrorHandler(new DeadLetterPublishingRecoverer(kafka), backoff);
		handler.setResetStateOnExceptionChange(false);
		// A JSON null cannot be converted into a Spring message payload.
		handler.addNotRetryableExceptions(IllegalArgumentException.class);
		handler.setRetryListeners(new RetryListener() {
			@Override
			public void failedDelivery(ConsumerRecord<?, ?> record, Exception failure, int attempt) {
				// Exception messages can include the original payload.
				log.warn("Kafka record {} failed on attempt {}: {}", KafkaUtils.format(record), attempt,
						NestedExceptionUtils.getMostSpecificCause(failure).getClass().getName());
			}

			@Override
			public void recovered(ConsumerRecord<?, ?> record, Exception failure) {
				log.warn("Sent Kafka record {} to event-outcomes-dlt", KafkaUtils.format(record));
			}
		});
		return handler;
	}
}
