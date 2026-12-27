package io.github.rijekadrina.betsettlement.bet;

import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.jdbc.Sql;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Transactional
class BetSettlementTests {

	@Autowired
	private BetRepository bets;

	@Autowired
	private BetSettlementService service;

	@Test
	void settlesOnlyPendingMatchWinnerBetsForTheGivenEvent() {
		assertThat(bets.pendingMatchWinnerIds("E1")).containsExactly("B1", "B2");
		assertThat(service.settle("B1", "E1", "REAL")).isTrue();
		assertThat(service.settle("B2", "E1", "REAL")).isTrue();

		assertThat(bets.pendingMatchWinnerIds("E1")).isEmpty();
		assertThat(bets.findAllByOrderById()).extracting(Bet::getStatus)
				.containsExactly(BetStatus.WON, BetStatus.LOST, BetStatus.PENDING, BetStatus.PENDING);
	}

	@Test
	void ignoresDuplicateCommandsAndNeverOverwritesAFinalResult() {
		assertThat(service.settle("B1", "E1", "REAL")).isTrue();
		assertThat(service.settle("B1", "E1", "REAL")).isFalse();
		assertThat(service.settle("B1", "E1", "BARCA")).isFalse();
		assertThat(bets.findById("B1").orElseThrow().getStatus()).isEqualTo(BetStatus.WON);
	}

	@Test
	@Transactional(propagation = Propagation.NOT_SUPPORTED)
	@Sql(statements = "update bets set status = 'PENDING' where id = 'B3'", executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD)
	void onlyOneConcurrentDeliveryChangesTheBet() throws Exception {
		var start = new CyclicBarrier(2);
		Callable<Boolean> delivery = () -> {
			start.await(5, TimeUnit.SECONDS);
			return service.settle("B3", "E2", "ARSENAL");
		};

		try (var pool = Executors.newFixedThreadPool(2)) {
			var first = pool.submit(delivery);
			var second = pool.submit(delivery);
			assertThat(first.get(10, TimeUnit.SECONDS)).isNotEqualTo(second.get(10, TimeUnit.SECONDS));
		}
		assertThat(bets.findById("B3").orElseThrow().getStatus()).isEqualTo(BetStatus.WON);
	}

	@Test
	void skipsMissingBetsMismatchedEventsAndUnsupportedMarkets() {
		assertThat(service.settle("unknown", "E1", "REAL")).isFalse();
		assertThat(service.settle("B3", "E1", "REAL")).isFalse();
		assertThat(service.settle("B4", "E1", "REAL")).isFalse();
		assertThat(bets.findAllByOrderById()).extracting(Bet::getStatus).containsOnly(BetStatus.PENDING);
	}
}
