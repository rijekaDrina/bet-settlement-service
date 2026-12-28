package io.github.rijekadrina.betsettlement.settlement;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

import io.github.rijekadrina.betsettlement.bet.Bet;
import io.github.rijekadrina.betsettlement.bet.BetRepository;
import io.github.rijekadrina.betsettlement.bet.BetSettlementService;
import io.github.rijekadrina.betsettlement.bet.BetStatus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@SpringBootTest
@Transactional
class SettlementMessagingTests {

	private static final String OUTCOME = """
			{"eventId":"E1","eventName":"Final","eventWinnerId":"REAL"}
			""";

	@Autowired
	private BetRepository bets;
	@Autowired
	private BetSettlementService service;
	@Autowired
	private JsonMapper json;
	@Autowired
	private Validator validator;

	@Test
	void onlyTheRocketMqConsumerSettlesTheSelectedBets() {
		var commands = new ArrayList<SettleBetCommand>();
		var kafka = new KafkaOutcomeListener(json, validator, bets, commands::add);
		var rocket = new RocketMqSettlementListener(json, validator, service);

		kafka.onOutcome(OUTCOME);
		assertThat(commands).containsExactly(
				new SettleBetCommand("B1", "E1", "REAL"), new SettleBetCommand("B2", "E1", "REAL"));
		assertThat(bets.findAllByOrderById()).extracting(Bet::getStatus).containsOnly(BetStatus.PENDING);

		for (var command : commands) {
			String body = json.writeValueAsString(command);
			assertThat(rocket.consume(message(body))).isEqualTo(ConsumeResult.SUCCESS);
			assertThat(rocket.consume(message(body))).isEqualTo(ConsumeResult.SUCCESS);
		}
		assertThat(bets.findAllByOrderById()).extracting(Bet::getStatus)
				.containsExactly(BetStatus.WON, BetStatus.LOST, BetStatus.PENDING, BetStatus.PENDING);
		commands.clear();
		kafka.onOutcome(OUTCOME);
		assertThat(commands).isEmpty();
	}

	@Test
	void replayAfterPartialFailureOnlyPublishesTheRemainingPendingBet() {
		var rocket = new RocketMqSettlementListener(json, validator, service);
		List<String> attempted = new ArrayList<>();
		var kafka = new KafkaOutcomeListener(json, validator, bets, command -> {
			attempted.add(command.betId());
			if (attempted.size() == 2) {
				throw new IllegalStateException("broker unavailable");
			}
			var result = rocket.consume(message(json.writeValueAsString(command)));
			assertThat(result).isEqualTo(ConsumeResult.SUCCESS);
		});

		assertThatThrownBy(() -> kafka.onOutcome(OUTCOME)).hasMessage("broker unavailable");
		assertThat(bets.pendingMatchWinnerIds("E1")).containsExactly("B2");

		kafka.onOutcome(OUTCOME);
		assertThat(attempted).containsExactly("B1", "B2", "B2");
		assertThat(bets.findAllByOrderById()).extracting(Bet::getStatus)
				.containsExactly(BetStatus.WON, BetStatus.LOST, BetStatus.PENDING, BetStatus.PENDING);
	}

	@Test
	void missingWinnerCannotTurnABetIntoALoss() {
		var kafka = new KafkaOutcomeListener(json, validator, bets, mock(SettlementPublisher.class));
		assertThatThrownBy(() -> kafka.onOutcome("""
				{"eventId":"E1","eventName":"Final"}
				""")).isInstanceOf(ConstraintViolationException.class);

		var rocket = new RocketMqSettlementListener(json, validator, service);
		assertThat(rocket.consume(message("""
				{"betId":"B1","eventId":"E1"}
				"""))).isEqualTo(ConsumeResult.FAILURE);
		assertThat(bets.pendingMatchWinnerIds("E1")).containsExactly("B1", "B2");
	}

	@Test
	@ExtendWith(OutputCaptureExtension.class)
	void rejectsMalformedCommandsWithoutLoggingTheirContents(CapturedOutput output) {
		var rocket = new RocketMqSettlementListener(json, validator, service);
		assertThat(rocket.consume(message("PRIVATE_PAYLOAD"))).isEqualTo(ConsumeResult.FAILURE);
		assertThat(rocket.consume(message("null"))).isEqualTo(ConsumeResult.FAILURE);
		assertThat(output).contains("Invalid settlement command").doesNotContain("PRIVATE_PAYLOAD");
	}

	@Test
	void doesNotAcknowledgeAFailedSettlement() {
		var unavailable = mock(BetSettlementService.class);
		when(unavailable.settle("B1", "E1", "REAL")).thenThrow(new IllegalStateException("database unavailable"));
		var rocket = new RocketMqSettlementListener(json, validator, unavailable);
		String body = json.writeValueAsString(new SettleBetCommand("B1", "E1", "REAL"));

		assertThat(rocket.consume(message(body))).isEqualTo(ConsumeResult.FAILURE);
	}

	private MessageView message(String body) {
		var message = mock(MessageView.class);
		when(message.getBody()).thenReturn(ByteBuffer.wrap(body.getBytes(StandardCharsets.UTF_8)));
		return message;
	}
}
