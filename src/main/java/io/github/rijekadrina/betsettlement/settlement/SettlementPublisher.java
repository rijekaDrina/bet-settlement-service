package io.github.rijekadrina.betsettlement.settlement;

interface SettlementPublisher {

	void publish(SettleBetCommand command);
}
