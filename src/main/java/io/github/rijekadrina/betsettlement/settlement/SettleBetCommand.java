package io.github.rijekadrina.betsettlement.settlement;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;

record SettleBetCommand(
		@NotBlank String betId,
		@NotBlank String eventId,
		@NotBlank @Pattern(regexp = "[A-Za-z0-9_-]{1,128}") String eventWinnerId) {
}
