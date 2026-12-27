package io.github.rijekadrina.betsettlement.outcome;

import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
class EventOutcomeController {

	private final OutcomePublisher publisher;

	EventOutcomeController(OutcomePublisher publisher) {
		this.publisher = publisher;
	}

	@PostMapping("/event-outcomes")
	ResponseEntity<Void> publish(@Valid @RequestBody EventOutcome outcome) {
		return publisher.publishAndAwaitAck(outcome)
				? ResponseEntity.accepted().build()
				: ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build();
	}
}
