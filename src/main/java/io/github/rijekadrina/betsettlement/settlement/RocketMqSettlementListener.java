package io.github.rijekadrina.betsettlement.settlement;

import java.nio.charset.StandardCharsets;

import jakarta.validation.Validator;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.MessageListener;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import io.github.rijekadrina.betsettlement.bet.BetSettlementService;

class RocketMqSettlementListener implements MessageListener {

	private static final Logger log = LoggerFactory.getLogger(RocketMqSettlementListener.class);

	private final JsonMapper json;
	private final Validator validator;
	private final BetSettlementService service;

	RocketMqSettlementListener(JsonMapper json, Validator validator, BetSettlementService service) {
		this.json = json;
		this.validator = validator;
		this.service = service;
	}

	@Override
	public ConsumeResult consume(MessageView message) {
		try {
			String body = StandardCharsets.UTF_8.decode(message.getBody()).toString();
			var command = json.readValue(body, SettleBetCommand.class);
			if (command == null || !validator.validate(command).isEmpty()) {
				log.warn("Invalid settlement command, messageId={}", message.getMessageId());
				return ConsumeResult.FAILURE;
			}
			boolean applied = service.settle(command.betId(), command.eventId(), command.eventWinnerId());
			if (applied) {
				log.info("Settled betId={} eventId={} messageId={}", command.betId(), command.eventId(),
						message.getMessageId());
			}
			else {
				log.info("Skipped settlement messageId={}", message.getMessageId());
			}
			return ConsumeResult.SUCCESS;
		}
		catch (JacksonException ex) {
			log.warn("Invalid settlement command, messageId={} error={}", message.getMessageId(),
					ex.getClass().getSimpleName());
			return ConsumeResult.FAILURE;
		}
		catch (RuntimeException ex) {
			log.error("Settlement failed, messageId={}", message.getMessageId(), ex);
			return ConsumeResult.FAILURE;
		}
	}
}
