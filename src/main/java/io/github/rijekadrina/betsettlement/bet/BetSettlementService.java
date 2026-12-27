package io.github.rijekadrina.betsettlement.bet;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class BetSettlementService {

	private final BetRepository bets;

	BetSettlementService(BetRepository bets) {
		this.bets = bets;
	}

	@Transactional
	public boolean settle(String betId, String eventId, String eventWinnerId) {
		return bets.findById(betId)
				.map(bet -> bets.settleIfPending(betId, eventId, bet.resultFor(eventWinnerId)) == 1)
				.orElse(false);
	}
}
