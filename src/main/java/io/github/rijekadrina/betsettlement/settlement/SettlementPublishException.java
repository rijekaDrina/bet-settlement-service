package io.github.rijekadrina.betsettlement.settlement;

class SettlementPublishException extends RuntimeException {

	SettlementPublishException(String betId, Throwable cause) {
		super("Could not publish settlement for bet " + betId, cause);
	}
}
