package io.github.rijekadrina.betsettlement;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.test.web.servlet.client.RestTestClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class SettlementIT {

	private final String project = "settlement-it-" + UUID.randomUUID();

	@Test
	void settlesOnlyPendingMatchWinnerBetsForThePublishedEvent() throws Exception {
		try {
			compose("up", "--build", "--wait", "--wait-timeout", "180");
			var requests = new JdkClientHttpRequestFactory();
			requests.setReadTimeout(Duration.ofSeconds(10));
			var api = RestTestClient.bindToServer(requests).baseUrl("http://127.0.0.1:8080").build();
			assertThat(bets(api)).containsExactlyInAnyOrder(
					new BetState("B1", "PENDING"), new BetState("B2", "PENDING"),
					new BetState("B3", "PENDING"), new BetState("B4", "PENDING"));

			api.post().uri("/event-outcomes").contentType(MediaType.APPLICATION_JSON).body("""
					{"eventId":"E1","eventName":"Real Madrid vs Barcelona","eventWinnerId":"REAL"}
					""").exchange().expectStatus().isAccepted();

			await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofSeconds(1)).untilAsserted(() ->
					assertThat(bets(api)).containsExactlyInAnyOrder(
							new BetState("B1", "WON"), new BetState("B2", "LOST"),
							new BetState("B3", "PENDING"), new BetState("B4", "PENDING")));
		}
		catch (Exception | AssertionError failure) {
			try {
				compose("logs", "--tail=60");
			}
			catch (Exception | AssertionError logFailure) {
				failure.addSuppressed(logFailure);
			}
			throw failure;
		}
	}

	@AfterEach
	void stopStack() throws Exception {
		compose("down", "-v", "--rmi", "local");
	}

	private BetState[] bets(RestTestClient api) {
		return api.get().uri("/bets").exchange().expectStatus().isOk()
				.returnResult(BetState[].class).getResponseBody();
	}

	private void compose(String... args) throws Exception {
		var builder = new ProcessBuilder("docker", "compose", "-f", "compose.yaml", "-p", project);
		builder.command().addAll(List.of(args));
		var process = builder.redirectErrorStream(true).start();
		process.getInputStream().transferTo(System.out);
		assertThat(process.waitFor()).as("docker compose %s", args[0]).isZero();
	}

	private record BetState(String id, String status) {
	}
}
