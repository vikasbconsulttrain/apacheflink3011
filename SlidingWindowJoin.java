package com.training.flink;

import java.math.BigDecimal;
import java.time.Duration;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.JoinFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;

import com.training.flink.Runner.Job;

public class SlidingWindowJoin extends Job {

	public interface event { public long eventTimeMillis(); }

	public record TransferEvent(String accountId, String transferId, String rail, BigDecimal amountUsd,
			long eventTimeMillis) implements event {}

	public record RiskSignalEvent(String accountId, String signalId, String riskCode, double riskScore,
			long eventTimeMillis) implements event {}

	public record CorrelatedAlert(String accountId, String transferId, String signalId, String rail,
			BigDecimal amountUsd, String riskCode, double riskScore) {}

	@Override
	public void run() throws Exception {
		WatermarkStrategy<TransferEvent> transferWatermarks = watermark(15);
		WatermarkStrategy<RiskSignalEvent> riskWatermarks = watermark(15);

		DataStream<TransferEvent> transfers = env.fromData(
				new TransferEvent("ACCT-88412", "TXN-9001", "FEDNOW", new BigDecimal("14500.00"), 1_740_000_100_000L),
				new TransferEvent("ACCT-10293", "TXN-9002", "ACH", new BigDecimal("620.00"), 1_740_000_160_000L))
				.assignTimestampsAndWatermarks(transferWatermarks);

		DataStream<RiskSignalEvent> riskSignals = env
				.fromData(new RiskSignalEvent("ACCT-88412", "SIG-441", "NEW_PAYEE_VELOCITY", 0.91, 1_740_000_130_000L))
				.assignTimestampsAndWatermarks(riskWatermarks);

		// 10-minute sliding window advancing every 2 minutes on event time
		DataStream<CorrelatedAlert> correlatedAlerts = transfers.join(riskSignals).where(TransferEvent::accountId)
				.equalTo(RiskSignalEvent::accountId)
				.window(SlidingEventTimeWindows.of(Duration.ofMinutes(10), Duration.ofMinutes(2)))
				.apply((JoinFunction<TransferEvent, RiskSignalEvent, CorrelatedAlert>) (transfer,
						signal) -> new CorrelatedAlert(transfer.accountId(), transfer.transferId(), signal.signalId(),
								transfer.rail(), transfer.amountUsd(), signal.riskCode(), signal.riskScore()));

		correlatedAlerts.print(name());
		env.execute(name());
	}

	private <T extends event> WatermarkStrategy<T> watermark(int seconds) {
		WatermarkStrategy<T> transferWatermarks = WatermarkStrategy
				.<T>forBoundedOutOfOrderness(Duration.ofSeconds(seconds))
				.withTimestampAssigner((_event, ts) -> _event.eventTimeMillis());
		return transferWatermarks;
	}
}
