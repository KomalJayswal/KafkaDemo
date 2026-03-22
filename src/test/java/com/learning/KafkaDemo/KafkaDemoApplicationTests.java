package com.learning.KafkaDemo;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;

/**
 * Uses an in-memory broker so tests do not require Docker.
 */
@SpringBootTest(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
@EmbeddedKafka(partitions = 3, topics = "demo-topic")
class KafkaDemoApplicationTests {

	@Test
	void contextLoads() {
	}

}
