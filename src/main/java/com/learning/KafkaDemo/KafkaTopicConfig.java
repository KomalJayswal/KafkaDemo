package com.learning.KafkaDemo;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares the demo topic so Spring creates it on startup (when the broker allows it).
 * <p>
 * If you still see "Topic … not present in metadata", Kafka is likely not running on
 * {@code localhost:9092}, or the broker blocks auto-creation—then create the topic manually
 * (see README).
 */
@Configuration
public class KafkaTopicConfig {

	@Bean
	public NewTopic demoTopic() {
		return TopicBuilder.name(ProducerService.TOPIC)
				.partitions(ProducerService.PARTITION_COUNT)
				.replicas(1)
				.build();
	}
}
