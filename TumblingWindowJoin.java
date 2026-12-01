package com.training.flink;

import java.math.BigDecimal;
import java.time.Duration;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.JoinFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;

import com.training.flink.Runner.Job;

public class TumblingWindowJoin extends Job {

	public record PaymentAuth(String paymentId, String routingNumber, BigDecimal amountUsd, long eventTimeMs) {}

	public record SettlementEvent(String paymentId, String fedRefId, String status, long eventTimeMs) {}

	public record ReconciledPayment(String paymentId, String routingNumber, String fedRefId, BigDecimal amountUsd,
			String status) {}

	@Override
	public void run() throws Exception {
		WatermarkStrategy<PaymentAuth> authWatermarks = WatermarkStrategy
				.<PaymentAuth>forBoundedOutOfOrderness(Duration.ofSeconds(10))
				.withTimestampAssigner((event, ts) -> event.eventTimeMs()).withIdleness(Duration.ofSeconds(30));

		WatermarkStrategy<SettlementEvent> settlementWatermarks = WatermarkStrategy
				.<SettlementEvent>forBoundedOutOfOrderness(Duration.ofSeconds(10))
				.withTimestampAssigner((event, ts) -> event.eventTimeMs()).withIdleness(Duration.ofSeconds(30));

		DataStream<PaymentAuth> auths = env
				.fromData(new PaymentAuth("PAY-9001", "021000021", new BigDecimal("25000.00"), 1_700_000_010_000L))
				.assignTimestampsAndWatermarks(authWatermarks);

		DataStream<SettlementEvent> settlements = env
				.fromData(new SettlementEvent("PAY-9001", "FED-2026-8841", "SETTLED", 1_700_000_025_000L))
				.assignTimestampsAndWatermarks(settlementWatermarks);

		DataStream<ReconciledPayment> reconciled = //
				auths.join(settlements).where(PaymentAuth::paymentId).equalTo(SettlementEvent::paymentId) //
						.window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
						.apply((JoinFunction<PaymentAuth, SettlementEvent, ReconciledPayment>) (auth,
								settle) -> new ReconciledPayment(auth.paymentId(), auth.routingNumber(),
										settle.fedRefId(), auth.amountUsd(), settle.status()));

		reconciled.print(name());
		env.execute(name());
	}
}
