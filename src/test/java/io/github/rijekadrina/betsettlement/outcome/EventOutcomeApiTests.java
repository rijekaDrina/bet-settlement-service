package io.github.rijekadrina.betsettlement.outcome;

import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockReset;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.skyscreamer.jsonassert.JSONAssert.assertEquals;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = "app.kafka.ack-timeout=100ms")
class EventOutcomeApiTests {

	private static final String OUTCOME = """
			{"eventId":"E1","eventName":"Real Madrid vs Barcelona","eventWinnerId":"REAL"}
			""";

	@MockitoBean(reset = MockReset.BEFORE)
	private KafkaTemplate<String, String> kafka;

	private MockMvc mvc;

	@BeforeEach
	void setUp(WebApplicationContext context) {
		mvc = MockMvcBuilders.webAppContextSetup(context).build();
	}

	@Test
	void publishesTheCompleteOutcomeWithTheEventIdAsKey() throws Exception {
		when(kafka.send(anyString(), anyString(), anyString())).thenReturn(CompletableFuture.completedFuture(null));
		String eventId = "E-1_" + "x".repeat(124);
		String body = OUTCOME.replace("E1", eventId)
				.replace("REAL", "R-1_" + "y".repeat(124))
				.replace("Real Madrid vs Barcelona", "Šahtar – Čukarički ⚽");

		mvc.perform(post("/event-outcomes").contentType(MediaType.APPLICATION_JSON).content(body))
				.andExpect(status().isAccepted());

		var value = ArgumentCaptor.forClass(String.class);
		verify(kafka).send(eq("event-outcomes"), eq(eventId), value.capture());
		assertEquals(body, value.getValue(), true);
	}

	@ParameterizedTest
	@MethodSource("invalidOutcomes")
	void rejectsInvalidOutcomesBeforePublishing(String body) throws Exception {
		mvc.perform(post("/event-outcomes").contentType(MediaType.APPLICATION_JSON).content(body))
				.andExpect(status().isBadRequest())
				.andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
				.andExpect(jsonPath("$.status").value(400))
				.andExpect(jsonPath("$.detail").isNotEmpty());
		verifyNoInteractions(kafka);
	}

	private static Stream<String> invalidOutcomes() {
		return Stream.of("{",
				"{\"eventName\":\"Final\",\"eventWinnerId\":\"REAL\"}",
				OUTCOME.replace("Real Madrid vs Barcelona", "  "),
				OUTCOME.replace("\"REAL\"", "null"),
				OUTCOME.replace("REAL", "REAL "),
				OUTCOME.replace("E1", "E\\u200B1"),
				OUTCOME.replace("E1", "x".repeat(129)),
				OUTCOME.replace("REAL", "x".repeat(129)));
	}

	@Test
	void returnsUnavailableWhenTheBrokerDoesNotAcknowledgeInTime() throws Exception {
		when(kafka.send(anyString(), anyString(), anyString())).thenReturn(new CompletableFuture<>());
		assertUnavailable();
	}

	@Test
	void returnsUnavailableWhenDeliveryFails() throws Exception {
		when(kafka.send(anyString(), anyString(), anyString()))
				.thenReturn(CompletableFuture.failedFuture(new IllegalStateException("delivery failed")));
		assertUnavailable();
	}

	@Test
	void returnsUnavailableWhenMetadataCannotBeFetched() throws Exception {
		when(kafka.send(anyString(), anyString(), anyString()))
				.thenThrow(new org.apache.kafka.common.errors.TimeoutException("metadata unavailable"));
		assertUnavailable();
	}

	private void assertUnavailable() throws Exception {
		mvc.perform(post("/event-outcomes").contentType(MediaType.APPLICATION_JSON).content(OUTCOME))
				.andExpect(status().isServiceUnavailable())
				.andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
				.andExpect(jsonPath("$.status").value(503))
				.andExpect(jsonPath("$.detail").value("Kafka publication was not confirmed. The outcome may still be delivered."));
	}
}
