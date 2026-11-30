package com.training.flink.util;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcStatementBuilder;
import org.apache.flink.connector.jdbc.core.datastream.sink.JdbcSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;

public class InOut {

	public static KafkaSink<String> kafkaSink(String out) {
		KafkaSink<String> sink = KafkaSink.<String>builder().setBootstrapServers("localhost:9092")
				.setRecordSerializer(KafkaRecordSerializationSchema.<String>builder().setTopic(out)
						.setValueSerializationSchema(new SimpleStringSchema()).build())
				.setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE).build();
		return sink;
	}

	public static KafkaSource<String> kafkaSource(String input) {
		KafkaSource<String> source = KafkaSource.<String>builder().setBootstrapServers("localhost:9092")
				.setTopics(input).setGroupId("flink-group").setStartingOffsets(OffsetsInitializer.earliest())
				.setValueOnlyDeserializer(new SimpleStringSchema()).build();
		return source;
	}


}
