package com.training.flink;

import static java.util.Arrays.*;

import java.util.HashMap;
import java.util.Map;
import java.util.stream.Stream;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

public class WordCountState {

	public static void main(String[] args) throws Exception {
		Configuration jobConfig = parseArgsToConfiguration(args);
		final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(jobConfig);

		// source
		DataStream<String> collectStream = env.fromData(asList("first", "second", "third", "first", "fourth", "last"));

		// transformation
		DataStream<Tuple2<Integer, String>> source = collectStream
				.flatMap((String value, Collector<Tuple2<Integer, String>> out) -> Stream.of(value.split("\\s+")) //
						.filter(w -> !w.isEmpty()) //
						.forEach(word -> out.collect(Tuple2.of(1, word)))) //
				.returns(Types.TUPLE(Types.INT, Types.STRING)).setParallelism(2);

		// stateful transformation (pass a fresh RichFlatMapFunction instance)
		DataStream<String> wordCountStream = source.keyBy(k -> k.f0).flatMap(new CollectWordCounts()).setParallelism(2);

		// sink
		wordCountStream.print();

		env.execute(WordCountState.class.getSimpleName());
	}

	private static Configuration parseArgsToConfiguration(String[] args) {
		Configuration config = new Configuration();
		for (int i = 0; i < args.length - 1; i++) {
			if (args[i].startsWith("--") && args[i].length() > 2) {
				config.setString(args[i].substring(2), args[i + 1]);
				i++;
			}
		}

		return config;
	}

	@SuppressWarnings("serial")
	public static class CollectWordCounts extends RichFlatMapFunction<Tuple2<Integer, String>, String> {
		private transient ValueState<Map<String, Integer>> state;
		private transient Counter eventCounter;

		@Override
		public void open(OpenContext openContext) {
			ValueStateDescriptor<Map<String, Integer>> descriptor = new ValueStateDescriptor<>("state",
					TypeInformation.of(new TypeHint<>() {}));
			state = getRuntimeContext().getState(descriptor);
			eventCounter = getRuntimeContext().getMetricGroup().counter("events");
		}

		@Override
		public void flatMap(Tuple2<Integer, String> input, Collector<String> out) throws Exception {
			eventCounter.inc();

			Map<String, Integer> current = state.value();
			if (current == null) { current = new HashMap<>(); }

			current.put(input.f1, current.getOrDefault(input.f1, 0) + 1);
			state.update(current);

			if ("last".equals(input.f1)) { out.collect(current.toString()); }
		}
	}

	@SuppressWarnings("serial")
	public static class CollectDistinctWords extends RichFlatMapFunction<Tuple2<Integer, String>, String> {
		private transient ListState<String> listState;

		@Override
		public void open(OpenContext openContext) {
			ListStateDescriptor<String> descriptor = new ListStateDescriptor<>("listState", String.class);
			listState = getRuntimeContext().getListState(descriptor);
		}

		@Override
		public void flatMap(Tuple2<Integer, String> input, Collector<String> out) throws Exception {
			Iterable<String> current = listState.get();

			if ("last".equals(input.f1)) {
				out.collect(current != null ? current.toString() : "[]");
				listState.clear();
				return;
			}

			boolean seen = false;
			if (current != null) { for (String word : current) { if (input.f1.equals(word)) { seen = true; break; } } }

			if (!seen) { listState.add(input.f1); }
		}
	}

	@SuppressWarnings("serial")
	public static class CollectTotalWordCount extends RichFlatMapFunction<Tuple2<Integer, String>, String> {
		private transient ReducingState<Integer> total;

		@Override
		public void open(OpenContext openContext) {
			ReducingStateDescriptor<Integer> descriptor = new ReducingStateDescriptor<>("total",
					new ReduceFunction<Integer>() {
						@Override
						public Integer reduce(Integer cumulative, Integer newInput) { return cumulative + newInput; }
					}, Integer.class);
			total = getRuntimeContext().getReducingState(descriptor);
		}

		@Override
		public void flatMap(Tuple2<Integer, String> input, Collector<String> out) throws Exception {
			if ("last".equals(input.f1)) {
				Integer currentTotal = total.get();
				out.collect(currentTotal != null ? currentTotal.toString() : "0");
				total.clear();
			} else {
				total.add(1);
			}
		}
	}
}
