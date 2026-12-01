package com.training.flink;

import java.util.Arrays;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import com.training.flink.Runner.Job;

public class SideOutput extends Job {

	private static OutputTag<String> side = new OutputTag<String>("side", TypeInformation.of(String.class));
	private static OutputTag<String> side4 = new OutputTag<String>("side4", TypeInformation.of(String.class));

	@Override
	public void run() throws Exception {

		SingleOutputStreamOperator<Tuple2<String, Integer>> stream = env. //
				fromData(Arrays.asList("first", "second", "third", "first", "second", "four")). //
				process(new Tokenizer());

		// regular output
		stream.keyBy(k -> k.f0).sum(1).print(); // regular

		// side output
		stream.getSideOutput(side).map(word -> " side " + word).print();
		stream.getSideOutput(side4).map(word -> " side4 " + word).print();

		env.execute(SideOutput.class.getSimpleName());
	}

	@SuppressWarnings("serial")
	public static final class Tokenizer extends ProcessFunction<String, Tuple2<String, Integer>> {

		@Override
		public void processElement(String value, Context context, Collector<Tuple2<String, Integer>> out)
				throws Exception {
			String[] tokens = value.toLowerCase().split("\\W+");
			for (String token : tokens) {
				if (token.length() > 0) { out.collect(new Tuple2<>(token, 1)); }

				if (token.length() > 5)
					context.output(side, token);
				
				if (token.length() == 4)
					context.output(side4, token);				
			}
		}
	}
}
