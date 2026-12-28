package io.github.rijekadrina.betsettlement.bet;

import java.util.List;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
class BetController {

	private final BetRepository bets;

	BetController(BetRepository bets) {
		this.bets = bets;
	}

	@GetMapping("/bets")
	List<BetResponse> bets() {
		return bets.findAllByOrderById().stream().map(BetResponse::from).toList();
	}
}
