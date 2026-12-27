package io.github.rijekadrina.betsettlement.outcome;

import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockReset;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.context.WebApplicationContext;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;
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

		mvc.perform(post("/event-outcomes").contentType(MediaType.APPLICATION_JSON).content(OUTCOME))
				.andExpect(status().isAccepted());

		var value = ArgumentCaptor.forClass(String.class);
		verify(kafka).send(eq("event-outcomes"), eq("E1"), value.capture());
		assertEquals(OUTCOME, value.getValue(), true);
	}

	@Test
	void publishesIdsAtTheLengthLimitAndAUnicodeNameUnchanged() throws Exception {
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
	@ValueSource(strings = {
			"""
			{"eventName":"Final","eventWinnerId":"REAL"}
			""",
			"""
			{"eventId":"E1","eventName":"  ","eventWinnerId":"REAL"}
			""",
			"""
			{"eventId":"E1","eventName":"Final","eventWinnerId":null}
			""",
			"{"
	})
	void rejectsInvalidOutcomesBeforePublishing(String body) throws Exception {
		mvc.perform(post("/event-outcomes").contentType(MediaType.APPLICATION_JSON).content(body))
				.andExpect(status().isBadRequest())
				.andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
				.andExpect(jsonPath("$.status").value(400))
				.andExpect(jsonPath("$.detail").isNotEmpty());
		verifyNoInteractions(kafka);
	}

	@ParameterizedTest
	@MethodSource("idsWithDisallowedCharacters")
	void rejectsDisallowedIdCharactersBeforePublishing(String validId, String invalidId) throws Exception {
		String body = OUTCOME.replace(validId, invalidId);
		mvc.perform(post("/event-outcomes").contentType(MediaType.APPLICATION_JSON).content(body))
				.andExpect(status().isBadRequest())
				.andExpect(result -> assertThat(result.getResolvedException())
						.isInstanceOf(MethodArgumentNotValidException.class));
		verifyNoInteractions(kafka);
	}

	private static Stream<Arguments> idsWithDisallowedCharacters() {
		return Stream.of("E1", "REAL")
				.flatMap(validId -> Stream.of("A B", "A\\nB", "A\\u00A0B", "A\\u200BB", "A\\uD800B")
						.map(invalidId -> arguments(validId, invalidId)));
	}

	@ParameterizedTest
	@ValueSource(strings = {"E1", "REAL"})
	void rejectsAnOversizedIdBeforePublishing(String validId) throws Exception {
		String body = OUTCOME.replace(validId, "x".repeat(129));
		mvc.perform(post("/event-outcomes").contentType(MediaType.APPLICATION_JSON).content(body))
				.andExpect(status().isBadRequest());
		verifyNoInteractions(kafka);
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
