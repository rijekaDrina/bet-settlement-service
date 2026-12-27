package io.github.rijekadrina.betsettlement.settlement;

import java.time.Duration;
import java.util.Map;

import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.PushConsumer;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ErrorHandlingUtils;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.util.backoff.FixedBackOff;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import io.github.rijekadrina.betsettlement.bet.BetRepository;
import io.github.rijekadrina.betsettlement.bet.BetSettlementService;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "app.messaging.enabled", matchIfMissing = true)
class SettlementMessaging {

	private static final Logger log = LoggerFactory.getLogger(SettlementMessaging.class);
	private static final String TOPIC = "bet-settlements";

	private final ClientServiceProvider provider = ClientServiceProvider.loadService();
	private final ClientConfiguration config;

	SettlementMessaging(@Value("${app.rocketmq.endpoints:localhost:8081}") String endpoints) {
		config = ClientConfiguration.newBuilder()
				.setEndpoints(endpoints)
				.enableSsl(false)
				.setRequestTimeout(Duration.ofSeconds(4))
				.build();
	}

	@Bean(destroyMethod = "close")
	Producer settlementProducer() throws ClientException {
		return provider.newProducerBuilder().setClientConfiguration(config).setTopics(TOPIC).build();
	}

	@Bean
	SettlementPublisher settlementPublisher(Producer producer, JsonMapper json) {
		return command -> {
			var message = provider.newMessageBuilder()
					.setTopic(TOPIC)
					.setKeys(command.betId())
					.setBody(json.writeValueAsBytes(command))
					.build();
			try {
				producer.send(message);
			}
			catch (ClientException | RuntimeException ex) {
				log.warn("Could not publish settlement for bet {}: {}", command.betId(), ex.toString());
				throw new SettlementPublishException(command.betId(), ex);
			}
		};
	}

	@Bean
	DefaultErrorHandler kafkaErrorHandler() {
		var handler = new DefaultErrorHandler(SettlementMessaging::logSkippedRecord);
		handler.addNotRetryableExceptions(JacksonException.class, ConstraintViolationException.class);
		handler.setBackOffFunction((record, ex) -> ex instanceof SettlementPublishException
				? new FixedBackOff(2_000, FixedBackOff.UNLIMITED_ATTEMPTS)
				: null);
		return handler;
	}

	private static void logSkippedRecord(ConsumerRecord<?, ?> record, Exception ex) {
		var cause = ErrorHandlingUtils.findRootCause(ex);
		// Jackson messages can quote the payload, so only the exception type is logged for them.
		log.error("Skipping Kafka record {}: {}", KafkaUtils.format(record), cause.getClass().getName(),
				cause instanceof JacksonException ? null : cause);
	}

	@Bean
	KafkaOutcomeListener outcomeListener(JsonMapper json, Validator validator, BetRepository bets,
			SettlementPublisher publisher) {
		return new KafkaOutcomeListener(json, validator, bets, publisher);
	}

	@Bean(destroyMethod = "close")
	PushConsumer settlementConsumer(JsonMapper json, Validator validator, BetSettlementService service)
			throws ClientException {
		return provider.newPushConsumerBuilder()
				.setClientConfiguration(config)
				.setConsumerGroup("bet-settlement-workers")
				.setSubscriptionExpressions(Map.of(TOPIC, FilterExpression.SUB_ALL))
				.setMessageListener(new RocketMqSettlementListener(json, validator, service))
				.build();
	}
}
