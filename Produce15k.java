package com.training.flink.util;

import java.util.Locale;
import java.util.Properties;
import java.util.concurrent.ThreadLocalRandom;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

public class Produce15k {

	public static void main(String[] args) {
		String topic = "wire";
		int totalRecords = 15_000;

		Properties props = new Properties();
		props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
		props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
		props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
		props.put(ProducerConfig.LINGER_MS_CONFIG, "5");
		props.put(ProducerConfig.BATCH_SIZE_CONFIG, "32768");

		long startNs = System.nanoTime();

		try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
			for (int i = 0; i < totalRecords; i++) {
				String key = Integer.toString(i);
				String acctId = "" + (i % 250);
				double amount = Math.round(ThreadLocalRandom.current().nextDouble(5.0, 250.0) * 100.0) / 100.0;

				String value = "TXN-" + key + "|ACCT-" + acctId + "|FEDWIRE|" + amount + "|021000021|APPROVED";

				producer.send(new ProducerRecord<>(topic, key, value));
			}
			producer.flush();
		}

		double elapsedSec = (System.nanoTime() - startNs) / 1_000_000_000.0;
		System.out.printf(Locale.US, "Sent %d records to '%s' in %.2fs%n", totalRecords, topic, elapsedSec);
	}
}
