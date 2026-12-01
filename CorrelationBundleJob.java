package com.training.flink.usecase;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import com.training.flink.Runner.Job;

public class CorrelationBundleJob extends Job {

	public record PaymentLegEvent(String correlationId, String legId, String accountId, String legType,
			BigDecimal amountUsd, int expectedLegs) {}

	public record PaymentBundle(String correlationId, List<PaymentLegEvent> legs, boolean complete) {}

	public record LedgerEntryUpdate(String correlationId, String accountId, BigDecimal principalUsd) {}

	public record FeeTableUpdate(String correlationId, String accountId, BigDecimal feeUsd) {}

	public record FxTableUpdate(String correlationId, String accountId, BigDecimal fxSpreadUsd) {}

	private static final OutputTag<FeeTableUpdate> FEE_TABLE_TAG = new OutputTag<>("fee-table-updates",
			TypeInformation.of(FeeTableUpdate.class));
	private static final OutputTag<FxTableUpdate> FX_TABLE_TAG = new OutputTag<>("fx-table-updates",
			TypeInformation.of(FxTableUpdate.class));

	@Override
	public void run() throws Exception {
		DataStream<PaymentLegEvent> legs = env.fromData(
				new PaymentLegEvent("CORR-501", "LEG-1", "ACCT-100", "PRINCIPAL", new BigDecimal("5000.00"), 3),
				new PaymentLegEvent("CORR-501", "LEG-2", "ACCT-100", "FEE", new BigDecimal("25.00"), 3),
				new PaymentLegEvent("CORR-501", "LEG-3", "ACCT-100", "FX_SPREAD", new BigDecimal("12.50"), 3));

		SingleOutputStreamOperator<PaymentBundle> bundles = legs.keyBy(PaymentLegEvent::correlationId)
				.process(new CorrelationBundleFunction(Duration.ofSeconds(30)));

		SingleOutputStreamOperator<LedgerEntryUpdate> ledgerUpdates = bundles.process(new MultiTableFanOutFunction());

		DataStream<FeeTableUpdate> feeUpdates = ledgerUpdates.getSideOutput(FEE_TABLE_TAG);
		DataStream<FxTableUpdate> fxUpdates = ledgerUpdates.getSideOutput(FX_TABLE_TAG);

		ledgerUpdates.print("TABLE_LEDGER_ENTRIES");
		feeUpdates.print("TABLE_FEE_POSTINGS");
		fxUpdates.print("TABLE_FX_ADJUSTMENTS");

		env.execute("Correlated Event Bundle Multi-Table Update");
	}

	@SuppressWarnings("serial")
	public static class CorrelationBundleFunction extends KeyedProcessFunction<String, PaymentLegEvent, PaymentBundle> {
		private final long timeoutMillis;
		private transient ListState<PaymentLegEvent> bufferedLegs;
		private transient ValueState<Long> timerTimestamp;

		public CorrelationBundleFunction(Duration timeout) { this.timeoutMillis = timeout.toMillis(); }

		@Override
		public void open(OpenContext openContext) throws Exception {
			bufferedLegs = getRuntimeContext().getListState(
					new ListStateDescriptor<>("buffered-legs", TypeInformation.of(PaymentLegEvent.class)));
			timerTimestamp = getRuntimeContext().getState(new ValueStateDescriptor<>("timer-ts", Long.class));
		}

		@Override
		public void processElement(PaymentLegEvent event, Context ctx, Collector<PaymentBundle> out) throws Exception {
			bufferedLegs.add(event);

			List<PaymentLegEvent> current = new ArrayList<>();
			for (PaymentLegEvent item : bufferedLegs.get()) { current.add(item); }

			if (current.size() >= event.expectedLegs()) {
				emitAndClear(current, true, ctx, out);
			} else if (timerTimestamp.value() == null) {
				long fireAt = ctx.timerService().currentProcessingTime() + timeoutMillis;
				ctx.timerService().registerProcessingTimeTimer(fireAt);
				timerTimestamp.update(fireAt);
			}
		}

		@Override
		public void onTimer(long timestamp, OnTimerContext ctx, Collector<PaymentBundle> out) throws Exception {
			List<PaymentLegEvent> current = new ArrayList<>();
			for (PaymentLegEvent item : bufferedLegs.get()) { current.add(item); }
			if (!current.isEmpty()) { emitAndClear(current, false, ctx, out); }
			timerTimestamp.clear();
		}

		private void emitAndClear(List<PaymentLegEvent> current, boolean complete, Context ctx,
				Collector<PaymentBundle> out) throws Exception {

			out.collect(new PaymentBundle(ctx.getCurrentKey(), List.copyOf(current), complete));
			bufferedLegs.clear();
			Long scheduled = timerTimestamp.value();
			if (scheduled != null) { ctx.timerService().deleteProcessingTimeTimer(scheduled); timerTimestamp.clear(); }
		}
	}

	@SuppressWarnings("serial")
	public static class MultiTableFanOutFunction extends ProcessFunction<PaymentBundle, LedgerEntryUpdate> {
		@Override
		public void processElement(PaymentBundle bundle, Context ctx, Collector<LedgerEntryUpdate> out) {
			for (PaymentLegEvent leg : bundle.legs()) {
				switch (leg.legType()) {
				case "PRINCIPAL" ->
					out.collect(new LedgerEntryUpdate(bundle.correlationId(), leg.accountId(), leg.amountUsd()));
				case "FEE" -> ctx.output(FEE_TABLE_TAG,
						new FeeTableUpdate(bundle.correlationId(), leg.accountId(), leg.amountUsd()));
				case "FX_SPREAD" -> ctx.output(FX_TABLE_TAG,
						new FxTableUpdate(bundle.correlationId(), leg.accountId(), leg.amountUsd()));
				default -> throw new IllegalArgumentException("Unsupported legType: " + leg.legType());
				}
			}
		}
	}
}
