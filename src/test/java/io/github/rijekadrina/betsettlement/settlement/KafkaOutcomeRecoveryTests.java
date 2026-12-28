package io.github.rijekadrina.betsettlement.settlement;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.consumer.PushConsumer;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentMatchers;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import io.github.rijekadrina.betsettlement.bet.BetRepository;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@SpringBootTest(properties = { "app.messaging.enabled=true", "app.kafka.retry-delay=1ms" })
@EmbeddedKafka(partitions = 1, brokerProperties = "auto.create.topics.enable=false")
@DirtiesContext
@MockitoSpyBean(types = KafkaTemplate.class)
@ExtendWith(OutputCaptureExtension.class)
class KafkaOutcomeRecoveryTests {

	private static final TopicPartition SOURCE = new TopicPartition("event-outcomes", 0);
	private static final String DLT = "event-outcomes-dlt";
	private static final String OUTCOME = """
			{"eventId":"E1","eventName":"Final","eventWinnerId":"REAL"}
			""";

	@Autowired
	private ConsumerFactory<String, String> consumers;
	@Autowired
	private KafkaTemplate<Object, Object> kafka;
	@MockitoBean
	private BetRepository bets;
	@MockitoBean
	private Producer producer;
	@MockitoBean
	private PushConsumer settlementConsumer;

	@Test
	void retriesFailedSendsBeforeCommittingTheOutcome() throws Exception {
		when(bets.pendingMatchWinnerIds("E1")).thenReturn(List.of("B1", "B2"));
		when(producer.send(any())).thenThrow(new ClientException("proxy unavailable")).thenReturn(null);

		long offset = publish(OUTCOME);
		try (var observer = consumers.createConsumer("bet-settlement-trigger", null)) {
			await().atMost(Duration.ofSeconds(10)).until(() -> committed(observer) == offset + 1);
		}
		verify(producer, times(2)).send(argThat(message -> message.getKeys().contains("B1")));
		verify(producer).send(argThat(message -> message.getKeys().contains("B2")));
	}

	@Test
	void changingFailuresShareOneRetryBudgetBeforeDeadLettering(CapturedOutput output) throws Exception {
		when(bets.pendingMatchWinnerIds("E1"))
				.thenThrow(new DataAccessResourceFailureException("database unavailable")).thenReturn(List.of("B1"));
		when(producer.send(any())).thenThrow(new ClientException("proxy unavailable"));

		assertDeadLetter(OUTCOME);
		verify(bets, times(6)).pendingMatchWinnerIds("E1");
		verify(producer, times(5)).send(any());
		assertThat(output).contains("DataAccessResourceFailureException", "ClientException", "attempt 6");
	}

	@Test
	void invalidPayloadsGoStraightToTheDeadLetterTopic(CapturedOutput output) throws Exception {
		for (String payload : new String[] { "UNREADABLE", "{\"eventId\":\"E1\",\"eventName\":\"Final\"}", "null", null }) {
			long offset = assertDeadLetter(payload);
			assertThat(output).containsOnlyOnce("Kafka record event-outcomes-0@" + offset + " failed");
		}
		verifyNoInteractions(bets, producer);
		assertThat(output).doesNotContain("UNREADABLE");
	}

	@Test
	void waitsForDeadLetterConfirmationBeforeCommitting() throws Exception {
		var confirmation = new CompletableFuture<SendResult<Object, Object>>();
		doReturn(confirmation).when(kafka).send(ArgumentMatchers.<ProducerRecord<Object, Object>>any());
		try (var observer = consumers.createConsumer("bet-settlement-trigger", null)) {
			long offset = publish("not-json");
			verify(kafka, timeout(10_000)).send(ArgumentMatchers.<ProducerRecord<Object, Object>>any());
			assertThat(committed(observer)).isLessThanOrEqualTo(offset);
			confirmation.complete(null);
			await().atMost(Duration.ofSeconds(10)).until(() -> committed(observer) == offset + 1);
		}
		finally {
			confirmation.complete(null);
		}
	}

	private long publish(String payload) throws Exception {
		return kafka.send(SOURCE.topic(), "E1", payload).get(10, TimeUnit.SECONDS).getRecordMetadata().offset();
	}

	private long committed(Consumer<String, String> observer) {
		var offset = observer.committed(Set.of(SOURCE)).get(SOURCE);
		return offset == null ? 0 : offset.offset();
	}

	private long assertDeadLetter(String payload) throws Exception {
		try (var reader = consumers.createConsumer("dlt-check", null)) {
			var partition = new TopicPartition(DLT, 0);
			reader.assign(List.of(partition));
			reader.seek(partition, reader.endOffsets(List.of(partition)).get(partition));
			long offset = publish(payload);
			var result = KafkaTestUtils.getSingleRecord(reader, DLT, Duration.ofSeconds(15));
			assertThat(result.key()).isEqualTo("E1");
			assertThat(result.value()).isEqualTo(payload);
			return offset;
		}
	}
}
