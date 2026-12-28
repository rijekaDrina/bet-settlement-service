package io.github.rijekadrina.betsettlement.settlement;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.consumer.PushConsumer;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.Bean;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import io.github.rijekadrina.betsettlement.bet.BetRepository;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@SpringBootTest(properties = { "app.messaging.enabled=true", "app.kafka.retry-delay=50ms" })
@ExtendWith(OutputCaptureExtension.class)
class KafkaOutcomeRecoveryTests {

	private static final String OUTCOME = """
			{"eventId":"E1","eventName":"Final","eventWinnerId":"REAL"}
			""";

	@MockitoBean
	private KafkaTemplate<String, String> kafka;
	@MockitoBean
	private BetRepository bets;
	@MockitoBean
	private Producer producer;
	@MockitoBean
	private PushConsumer settlementConsumer;
	@Autowired
	private InMemoryPartition partition;

	@Test
	void retriesFailedSendsBeforeCommittingTheOutcome() throws Exception {
		when(bets.pendingMatchWinnerIds("E1")).thenReturn(List.of("B1", "B2"));
		when(producer.send(any())).thenThrow(new ClientException("proxy unavailable")).thenReturn(null);

		long end = partition.append(OUTCOME);
		await().atMost(Duration.ofSeconds(10)).until(() -> partition.committed() == end);
		verify(producer, times(2)).send(argThat(message -> message.getKeys().contains("B1")));
		verify(producer).send(argThat(message -> message.getKeys().contains("B2")));
	}

	@Test
	void waitsForDeadLetterConfirmationAfterExhaustingTheRetryBudget() throws Exception {
		when(bets.pendingMatchWinnerIds("E1"))
				.thenThrow(new DataAccessResourceFailureException("database unavailable")).thenReturn(List.of("B1"));
		when(producer.send(any())).thenThrow(new ClientException("proxy unavailable"));
		var confirmation = new CompletableFuture<SendResult<String, String>>();
		when(kafka.send(ArgumentMatchers.<ProducerRecord<String, String>>any())).thenReturn(confirmation);

		long end = partition.append(OUTCOME);
		ArgumentCaptor<ProducerRecord<String, String>> deadLetter = ArgumentCaptor.captor();
		verify(kafka, timeout(5_000)).send(deadLetter.capture());
		assertThat(deadLetter.getValue().topic()).isEqualTo("event-outcomes-dlt");
		assertThat(deadLetter.getValue().key()).isEqualTo("key");
		assertThat(deadLetter.getValue().value()).isEqualTo(OUTCOME);
		assertThat(partition.committed()).isLessThan(end);
		confirmation.complete(null);
		await().atMost(Duration.ofSeconds(10)).until(() -> partition.committed() == end);
		verify(bets, times(4)).pendingMatchWinnerIds("E1");
		verify(producer, times(3)).send(any());
	}

	@Test
	void deadLettersInvalidRecordsAndProcessesTheNextOutcome(CapturedOutput output) throws Exception {
		when(bets.pendingMatchWinnerIds("E2")).thenReturn(List.of("B3"));
		when(kafka.send(ArgumentMatchers.<ProducerRecord<String, String>>any()))
				.thenReturn(CompletableFuture.completedFuture(null));
		long end = partition.append("UNREADABLE", "{\"eventId\":\"E2\",\"eventName\":\"Final\"}", "null", null, """
				{"eventId":"E2","eventName":"Final","eventWinnerId":"ARSENAL"}
				""");

		await().atMost(Duration.ofSeconds(10)).until(() -> partition.committed() == end);
		verify(producer).send(argThat(message -> message.getKeys().contains("B3")));
		verifyNoMoreInteractions(producer);
		verify(kafka, times(4)).send(ArgumentMatchers.<ProducerRecord<String, String>>any());
		assertThat(output).contains("Routing Kafka record event-outcomes-0@").doesNotContain("UNREADABLE");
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
