package io.github.rijekadrina.betsettlement.bet;

import java.math.BigDecimal;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "bets")
public class Bet {

	@Id
	private String id;

	@Column(nullable = false)
	private String userId;

	@Column(nullable = false)
	private String eventId;

	@Column(nullable = false)
	private String eventMarketId;

	@Column(nullable = false)
	private String selectedWinnerId;

	@Column(precision = 19, scale = 2, nullable = false)
	private BigDecimal betAmount;

	@Enumerated(EnumType.STRING)
	@Column(nullable = false)
	private BetStatus status;

	protected Bet() {
	}

	BetStatus resultFor(String eventWinnerId) {
		return selectedWinnerId.equals(eventWinnerId) ? BetStatus.WON : BetStatus.LOST;
	}

	public String getId() {
		return id;
	}

	public String getUserId() {
		return userId;
	}

	public String getEventId() {
		return eventId;
	}

	public String getEventMarketId() {
		return eventMarketId;
	}

	public String getSelectedWinnerId() {
		return selectedWinnerId;
	}

	public BigDecimal getBetAmount() {
		return betAmount;
	}

	public BetStatus getStatus() {
		return status;
	}
}
