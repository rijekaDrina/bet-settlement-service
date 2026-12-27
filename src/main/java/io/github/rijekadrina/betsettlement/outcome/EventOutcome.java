package io.github.rijekadrina.betsettlement.outcome;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

public record EventOutcome(
		@NotBlank @Size(max = 128) @Pattern(regexp = "[A-Za-z0-9_-]+") String eventId,
		@NotBlank @Size(max = 256) String eventName,
		@NotBlank @Size(max = 128) @Pattern(regexp = "[A-Za-z0-9_-]+") String eventWinnerId) {
}
