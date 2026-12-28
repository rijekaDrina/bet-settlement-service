package io.github.rijekadrina.betsettlement.bet;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.json.JsonCompareMode;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
class BetApiTests {

	@Test
	void listsOnlyPublicBetFieldsInIdOrder(WebApplicationContext context) throws Exception {
		var mvc = MockMvcBuilders.webAppContextSetup(context).build();
		mvc.perform(get("/bets"))
				.andExpect(status().isOk())
				.andExpect(content().json("""
						[
						  {"id":"B1","userId":"U1","eventId":"E1","eventMarketId":"MATCH_WINNER",
						   "selectedWinnerId":"REAL","betAmount":100.00,"status":"PENDING"},
						  {"id":"B2","userId":"U2","eventId":"E1","eventMarketId":"MATCH_WINNER",
						   "selectedWinnerId":"BARCA","betAmount":75.00,"status":"PENDING"},
						  {"id":"B3","userId":"U3","eventId":"E2","eventMarketId":"MATCH_WINNER",
						   "selectedWinnerId":"ARSENAL","betAmount":50.00,"status":"PENDING"},
						  {"id":"B4","userId":"U4","eventId":"E1","eventMarketId":"MOST_CORNERS",
						   "selectedWinnerId":"BARCA","betAmount":20.00,"status":"PENDING"}
						]
						""", JsonCompareMode.STRICT));
	}
}
