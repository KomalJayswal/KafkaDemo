package com.learning.KafkaDemo;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * Sends messages to Kafka and controls which <b>partition</b> each message lands in.
 * <p>
 * <b>Partitions:</b> A topic is split into ordered, append-only logs called partitions. Consumers in
 * the same group each get assigned different partitions, so work can happen in parallel—one thread
 * per partition (up to your concurrency setting).
 * <p>
 * <b>Keys and routing:</b> Normally the broker picks a partition using the message <i>key</i> (hash)
 * or a round-robin when the key is null. Here we use {@link KafkaTemplate#send(String, Integer, Object, Object)}
 * to set the <b>partition index explicitly</b>. That guarantees M1..M9 spread across partitions
 * 0, 1, and 2 in a repeating pattern so the demo always fills all partitions. We still set a
 * <b>key</b> ({@code key-p0}, {@code key-p1}, …) so you can recognize routing in Kafka tools; the
 * explicit partition is what actually selects the destination.
 */
@Service
public class ProducerService {

	private static final Logger log = LoggerFactory.getLogger(ProducerService.class);

	public static final String TOPIC = "demo-topic";

	/** Must match the topic you create (see README). */
	public static final int PARTITION_COUNT = 3;

	private final KafkaTemplate<String, String> kafkaTemplate;

	public ProducerService(KafkaTemplate<String, String> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	/**
	 * Publishes nine messages (M1..M9) to {@value #TOPIC}, cycling partitions {@code 0 → 1 → 2 → 0…}.
	 * <p>
	 * This makes <b>parallel consumption visible</b>: if messages only went to one partition, a
	 * single consumer thread would process them one after another. With three busy partitions
	 * and {@code concurrency = 3}, three threads can work at the same time.
	 */
	public void sendMessages() {
		for (int i = 1; i <= 9; i++) {
			String payload = "M" + i;
			int partition = (i - 1) % PARTITION_COUNT;
			String key = "key-p" + partition;

			kafkaTemplate.send(TOPIC, partition, key, payload);
			log.info("Produced: {} to partition {}", payload, partition);
		}
	}
}
