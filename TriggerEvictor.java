package com.training.flink;

import java.time.Duration;
import java.util.Iterator;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.ReducingState;
import org.apache.flink.api.common.state.ReducingStateDescriptor;
import org.apache.flink.api.common.typeutils.base.IntSerializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.evictors.Evictor;
import org.apache.flink.streaming.api.windowing.triggers.Trigger;
import org.apache.flink.streaming.api.windowing.triggers.TriggerResult;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.runtime.operators.windowing.TimestampedValue;
import org.apache.flink.util.Collector;

import com.training.flink.Runner.Job;

public class TriggerEvictor extends Job {

	public record SensorReading(String sensorId, double value, long timestamp) {}

	@Override
	public void run() throws Exception {
		WatermarkStrategy<SensorReading> watermarkStrategy = WatermarkStrategy
				.<SensorReading>forBoundedOutOfOrderness(Duration.ofSeconds(2))
				.withTimestampAssigner((event, recordTimestamp) -> event.timestamp());

		DataStream<SensorReading> readings = env.fromData(new SensorReading("s1", 21.5, 1_000L),
				new SensorReading("s1", 22.0, 2_000L), new SensorReading("s1", 22.8, 3_000L),
				new SensorReading("s1", 24.1, 9_500L), new SensorReading("s1", 25.0, 12_000L))
				.assignTimestampsAndWatermarks(watermarkStrategy);

		readings.keyBy(SensorReading::sensorId) //
				.window(TumblingEventTimeWindows.of(Duration.ofSeconds(10))) //
				.trigger(new CountOfThreeTrigger(3)) //
//				.evictor(new StaleReadingEvictor(5_000L)) //
				.process(new AverageReadingProcessFunction()) //
				.print();

		env.execute("Flink Trigger and Evictor Example");
	}

	@SuppressWarnings("serial")
	public static class CountOfThreeTrigger extends Trigger<SensorReading, TimeWindow> {
		private final int maxCount;
		private final ReducingStateDescriptor<Integer> countStateDesc = new ReducingStateDescriptor<>("element-count",
				Integer::sum, IntSerializer.INSTANCE);

		public CountOfThreeTrigger(int maxCount) { this.maxCount = maxCount; }

		@Override
		public TriggerResult onElement(SensorReading element, long timestamp, TimeWindow window, TriggerContext ctx)
				throws Exception {
			ctx.registerEventTimeTimer(window.maxTimestamp());

			ReducingState<Integer> countState = ctx.getPartitionedState(countStateDesc);
			int currentCount = (countState.get() == null ? 0 : countState.get()) + 1;
			countState.add(1);

			if (currentCount >= maxCount) { countState.clear(); return TriggerResult.FIRE; }
			return TriggerResult.CONTINUE;
		}

		@Override
		public TriggerResult onProcessingTime(long time, TimeWindow window, TriggerContext ctx) {
			return TriggerResult.CONTINUE;
		}

		@Override
		public TriggerResult onEventTime(long time, TimeWindow window, TriggerContext ctx) throws Exception {
			if (time == window.maxTimestamp()) {
				ctx.getPartitionedState(countStateDesc).clear();
				return TriggerResult.FIRE_AND_PURGE;
			}
			return TriggerResult.CONTINUE;
		}

		@Override
		public void clear(TimeWindow window, TriggerContext ctx) throws Exception {
			ctx.getPartitionedState(countStateDesc).clear();
			ctx.deleteEventTimeTimer(window.maxTimestamp());
		}
	}

	@SuppressWarnings("serial")
	public static class StaleReadingEvictor implements Evictor<SensorReading, TimeWindow> {
		private final long maxAgeMillis;

		public StaleReadingEvictor(long maxAgeMillis) { this.maxAgeMillis = maxAgeMillis; }

		@Override
		public void evictBefore(Iterable<TimestampedValue<SensorReading>> elements, int size, TimeWindow window,
				EvictorContext ctx) {
			long latestTimestamp = Long.MIN_VALUE;
			for (TimestampedValue<SensorReading> tv : elements) {
				if (tv.getValue().timestamp() > latestTimestamp) { latestTimestamp = tv.getValue().timestamp(); }
			}

			if (latestTimestamp == Long.MIN_VALUE) { return; }

			long cutoff = latestTimestamp - maxAgeMillis;
			Iterator<TimestampedValue<SensorReading>> iterator = elements.iterator();
			while (iterator.hasNext()) {
				TimestampedValue<SensorReading> tv = iterator.next();
				if (tv.getValue().timestamp() < cutoff) { iterator.remove(); }
			}
		}

		@Override
		public void evictAfter(Iterable<TimestampedValue<SensorReading>> elements, int size, TimeWindow window,
				EvictorContext ctx) {
			// No post-evaluation eviction needed here.
		}
	}

	@SuppressWarnings("serial")
	public static class AverageReadingProcessFunction
			extends ProcessWindowFunction<SensorReading, String, String, TimeWindow> {

		@Override
		public void process(String key, Context context, Iterable<SensorReading> elements, Collector<String> out) {
			double sum = 0.0;
			int count = 0;
			for (SensorReading reading : elements) {
				sum += reading.value();
				count++;
			}

			double avg = count > 0 ? sum / count : 0.0;
			out.collect(String.format("Key=%s Window=[%d, %d) RetainedCount=%d Avg=%.2f", key,
					context.window().getStart(), context.window().getEnd(), count, avg));
		}
	}
}
