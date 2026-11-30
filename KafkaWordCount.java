package com.training.flink;

import static com.training.flink.util.InOut.*;

import java.util.stream.Stream;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.util.Collector;

import com.training.flink.Runner.Job;

public class KafkaWordCount extends Job {

	@Override
	public void run() throws Exception {
		KafkaSource<String> source = kafkaSource("input");
		KafkaSink<String> sink = kafkaSink("output");

		env.enableCheckpointing(10_000L);
		DataStream<String> counts = env.fromSource(source, WatermarkStrategy.noWatermarks(), name() + " Source") //
				.filter(line -> line != null && !line.isBlank()) //
				.flatMap(tokenizer)
				.returns(Types.TUPLE(Types.STRING, Types.INT)) //
				.keyBy(tuple -> tuple.f0).sum(1).map(tuple -> tuple.f0 + ": " + tuple.f1);
		counts.sinkTo(sink).name(name() + " Sink");

		env.execute("Flink " + name());
	}

	public static final FlatMapFunction<String, Tuple2<String, Integer>> tokenizer = //
			(String line, Collector<Tuple2<String, Integer>> out) -> //
			Stream.of(line.split("\\s+")).filter(w -> !w.isEmpty()).forEach(word -> out.collect(Tuple2.of(word, 1)));
}
