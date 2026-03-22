package com.learning.KafkaDemo;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

/**
 * Consumes messages from Kafka.
 * <p>
 * <b>Parallel consumption:</b> {@code concurrency = "3"} starts up to three listener container
 * threads. The broker assigns each partition to at most one consumer in the group at a time, so
 * with three partitions and three threads, three partitions can be processed <i>at the same time</i>.
 * <p>
 * <b>Partition-level ordering:</b> Offsets inside a single partition always increase in order for
 * that partition. The total order across the whole topic is <i>not</i> defined—different partitions
 * are independent—so you will see interleaved log lines from different threads. That is expected.
 * <p>
 * <b>Same value as YAML:</b> {@code groupId} is duplicated here so the app still runs if the IDE
 * build does not copy {@code application.yml} into {@code target/classes}.
 */
@Service
public class ConsumerService {

	private static final Logger log = LoggerFactory.getLogger(ConsumerService.class);

	private static final int PROCESSING_DELAY_MS = 1000;

	public static final String GROUP_ID = "demo-group";

	@KafkaListener(
			topics = ProducerService.TOPIC,
			groupId = GROUP_ID,
			concurrency = "3"
	)
	public void listen(ConsumerRecord<String, String> record) throws InterruptedException {
		// Pretend each message takes work (makes parallel processing visible in logs).
		Thread.sleep(PROCESSING_DELAY_MS);

		String line = String.format(
				"[%s] | Partition-%d | Offset-%d | Message-%s",
				Thread.currentThread().getName(),
				record.partition(),
				record.offset(),
				record.value()
		);
		log.info(line);
	}
}
