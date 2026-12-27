package io.github.rijekadrina.betsettlement.outcome;

interface OutcomePublisher {

	boolean publishAndAwaitAck(EventOutcome outcome);
}
