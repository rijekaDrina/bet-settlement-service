package io.github.rijekadrina.betsettlement.settlement;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.consumer.PushConsumer;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@SpringBootTest(properties = "app.messaging.enabled=true")
@ExtendWith(OutputCaptureExtension.class)
class KafkaOutcomeRecoveryTests {

	@MockitoBean
	private Producer producer;
	@MockitoBean
	private PushConsumer settlementConsumer;
	@Autowired
	private InMemoryPartition partition;

	@Test
	void commitsTheOutcomeOnlyAfterItsCommandsArePublished() throws Exception {
		when(producer.send(any())).thenThrow(new ClientException("proxy unavailable"))
				.thenThrow(new IllegalStateException("connection refused"));

		long end = partition.append("""
				{"eventId":"E1","eventName":"Final","eventWinnerId":"REAL"}
				""");
		await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).until(() -> partition.committed() < end);
		verify(producer, atLeast(2)).send(any());

		reset(producer);
		await().atMost(Duration.ofSeconds(10)).until(() -> partition.committed() == end);
		verify(producer).send(argThat(message -> message.getKeys().contains("B1")));
		verify(producer).send(argThat(message -> message.getKeys().contains("B2")));
	}

	@Test
	void skipsInvalidRecordsAndPublishesTheNextOutcomeInThePartition(CapturedOutput output) throws Exception {
		long end = partition.append("UNREADABLE", "{\"eventId\":\"E2\",\"eventName\":\"Final\"}", "null", null, """
				{"eventId":"E2","eventName":"Final","eventWinnerId":"ARSENAL"}
				""");

		await().atMost(Duration.ofSeconds(10)).until(() -> partition.committed() == end);
		verify(producer).send(argThat(message -> message.getKeys().contains("B3")));
		verifyNoMoreInteractions(producer);
		assertThat(output).contains("Skipping Kafka record event-outcomes-0@").doesNotContain("UNREADABLE");
	}

	@TestConfiguration(proxyBeanMethods = false)
	static class KafkaWithoutBroker {

		@Bean
		InMemoryPartition partition() {
			return new InMemoryPartition();
		}

		@Bean
		ConsumerFactory<Object, Object> consumerFactory(KafkaProperties properties, InMemoryPartition partition) {
			return new DefaultKafkaConsumerFactory<>(KafkaConfigBuilder.of(properties).consumer().build()) {
				@Override
				protected Consumer<Object, Object> createRawConsumer(Map<String, Object> configs) {
					return partition;
				}
			};
		}
	}

	/** Serves the record at the current position, so seeking back redelivers it like a real partition. */
	static class InMemoryPartition extends MockConsumer<Object, Object> {

		private static final TopicPartition PARTITION = new TopicPartition("event-outcomes", 0);

		private final List<ConsumerRecord<Object, Object>> log = new ArrayList<>();

		InMemoryPartition() {
			super("earliest");
			updateBeginningOffsets(Map.of(PARTITION, 0L));
			schedulePollTask(() -> rebalance(List.of(PARTITION)));
		}

		synchronized long append(String... values) {
			for (String value : values) {
				log.add(new ConsumerRecord<>(PARTITION.topic(), PARTITION.partition(), log.size(), "key", value));
			}
			return log.size();
		}

		long committed() {
			var offset = committed(Set.of(PARTITION)).get(PARTITION);
			return offset == null ? 0 : offset.offset();
		}

		@Override
		public synchronized ConsumerRecords<Object, Object> poll(Duration timeout) {
			if (assignment().contains(PARTITION) && !paused().contains(PARTITION) && position(PARTITION) < log.size()) {
				addRecord(log.get((int) position(PARTITION)));
			}
			return super.poll(timeout);
		}
	}
}
