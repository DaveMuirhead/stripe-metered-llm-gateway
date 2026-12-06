package com.davemuirhead.metered_llm_gateway;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

@SpringBootTest
@Import(TestcontainersConfiguration.class)
class MeteredLlmGatewayApplicationTests {

	@Test
	void contextLoads() {
	}

}
