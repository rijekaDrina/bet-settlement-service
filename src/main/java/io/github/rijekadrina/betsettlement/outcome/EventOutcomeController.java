package io.github.rijekadrina.betsettlement.outcome;

import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
class EventOutcomeController {

	private final KafkaOutcomePublisher publisher;

	EventOutcomeController(KafkaOutcomePublisher publisher) {
		this.publisher = publisher;
	}

	@PostMapping("/event-outcomes")
	ResponseEntity<ProblemDetail> publish(@Valid @RequestBody EventOutcome outcome) {
		if (publisher.publishAndAwaitAck(outcome)) {
			return ResponseEntity.accepted().build();
		}
		var problem = ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE,
				"Kafka publication was not confirmed. The outcome may still be delivered.");
		return ResponseEntity.of(problem).build();
	}
}
