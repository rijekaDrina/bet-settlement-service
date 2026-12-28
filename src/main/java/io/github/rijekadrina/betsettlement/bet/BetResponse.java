package io.github.rijekadrina.betsettlement.bet;

import java.math.BigDecimal;

record BetResponse(String id, String userId, String eventId, String eventMarketId,
		String selectedWinnerId, BigDecimal betAmount, BetStatus status) {

	static BetResponse from(Bet bet) {
		return new BetResponse(bet.getId(), bet.getUserId(), bet.getEventId(), bet.getEventMarketId(),
				bet.getSelectedWinnerId(), bet.getBetAmount(), bet.getStatus());
	}
}
