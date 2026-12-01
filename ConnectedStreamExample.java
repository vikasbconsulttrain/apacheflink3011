package com.training.flink;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.co.RichCoFlatMapFunction;
import org.apache.flink.util.Collector;

import com.training.flink.Runner.Job;

public class ConnectedStreamExample extends Job {

	@SuppressWarnings("serial")
	@Override
	public void run() throws Exception {

		// source
		DataStream<String> source = env.fromData("first", "second", "third", "fourth", "second"); //
		DataStream<Tuple2<String, Integer>> eliminate = env.fromData( //
				Tuple2.of("second", 2), //
				Tuple2.of("third", 3)); //

		DataStream<String> result = source.connect(eliminate).keyBy(k -> k, t -> t.f0)
				.flatMap(new RichCoFlatMapFunction<String, Tuple2<String, Integer>, String>() {
					ValueState<Boolean> state;

					@Override
					public void flatMap1(String value, Collector<String> out) throws Exception {
						if (state.value() != null) {
							if (state.value())
								return;
						}

						out.collect(value);
					}

					@Override
					public void flatMap2(Tuple2<String, Integer> value, Collector<String> out) throws Exception {
						state.update(Boolean.TRUE);
					}

					@Override
					public void open(OpenContext openContext) {
						state = getRuntimeContext().getState(new ValueStateDescriptor<>("eliminator", Boolean.class));
					}
				}); //

		// sink
		result.print();

		env.execute(ConnectedStreamExample.class.getName());
	}
}
