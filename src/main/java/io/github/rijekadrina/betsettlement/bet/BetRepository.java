package io.github.rijekadrina.betsettlement.bet;

import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;

public interface BetRepository extends Repository<Bet, String> {

	List<Bet> findAllByOrderById();

	Optional<Bet> findById(String id);

	@Query("""
			select b.id from Bet b
			where b.eventId = :eventId and b.eventMarketId = 'MATCH_WINNER' and b.status = PENDING
			order by b.id
			""")
	List<String> pendingMatchWinnerIds(String eventId);

	@Modifying(clearAutomatically = true)
	@Query("""
			update Bet b set b.status = :result
			where b.id = :betId and b.eventId = :eventId
			  and b.eventMarketId = 'MATCH_WINNER' and b.status = PENDING
			""")
	int settleIfPending(String betId, String eventId, BetStatus result);
}
