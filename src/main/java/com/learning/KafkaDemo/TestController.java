package com.learning.KafkaDemo;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * HTTP trigger so you can fire the producer from a browser or {@code curl}.
 */
@RestController
public class TestController {

	private final ProducerService producerService;

	public TestController(ProducerService producerService) {
		this.producerService = producerService;
	}

	@GetMapping("/send")
	public ResponseEntity<String> send() {
		producerService.sendMessages();
		return ResponseEntity.ok("Sent M1–M9 to topic " + ProducerService.TOPIC + ". Watch application logs.");
	}
}
