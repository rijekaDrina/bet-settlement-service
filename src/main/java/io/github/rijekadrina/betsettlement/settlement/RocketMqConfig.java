package io.github.rijekadrina.betsettlement.settlement;

import java.time.Duration;
import java.util.Map;

import jakarta.validation.Validator;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.PushConsumer;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.json.JsonMapper;

import io.github.rijekadrina.betsettlement.bet.BetSettlementService;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "app.messaging.enabled", matchIfMissing = true)
class RocketMqConfig {

	private static final String TOPIC = "bet-settlements";

	private final ClientServiceProvider provider = ClientServiceProvider.loadService();
	private final ClientConfiguration config;

	RocketMqConfig(@Value("${app.rocketmq.endpoints:localhost:8081}") String endpoints) {
		config = ClientConfiguration.newBuilder()
				.setEndpoints(endpoints)
				.enableSsl(false)
				.setRequestTimeout(Duration.ofSeconds(4))
				.build();
	}

	@Bean(destroyMethod = "close")
	Producer settlementProducer() throws ClientException {
		// Let Kafka handle retries instead of multiplying them inside each send.
		return provider.newProducerBuilder()
				.setClientConfiguration(config)
				.setTopics(TOPIC)
				.setMaxAttempts(1)
				.build();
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
			catch (ClientException ex) {
				throw new IllegalStateException("Could not publish settlement for bet " + command.betId(), ex);
			}
		};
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
