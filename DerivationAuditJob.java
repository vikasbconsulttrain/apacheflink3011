package com.training.flink.usecase;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.UUID;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import com.training.flink.Runner.Job;

public class DerivationAuditJob extends Job {

	// "FEDWIRE", "ACH", "CARD"
	public record RawTransaction(String txnId, String accountId, BigDecimal amountUsd, String channel) {}

	public record DerivedTransaction(String txnId, String accountId, BigDecimal grossAmountUsd, BigDecimal feeUsd,
			BigDecimal netAmountUsd, String derivationId) {}

	public record AuditDerivationLog(String auditId, String derivationId, String txnId, String accountId,
			String ruleName, String inputSnapshot, String outputSnapshot, Instant recordedAt) {}

	private static final OutputTag<AuditDerivationLog> AUDIT_LOG_TAG = new OutputTag<>("derivation-audit-log",
			TypeInformation.of(AuditDerivationLog.class));

	@Override
	public void run() throws Exception {
		DataStream<RawTransaction> transactions = env.fromData(
				new RawTransaction("TXN-1001", "ACCT-8841", new BigDecimal("2500.00"), "FEDWIRE"),
				new RawTransaction("TXN-1002", "ACCT-3310", new BigDecimal("150.00"), "ACH"));

		SingleOutputStreamOperator<DerivedTransaction> derivedStream = transactions
				.process(new FeeDerivationProcessFunction());

		DataStream<AuditDerivationLog> auditStream = derivedStream.getSideOutput(AUDIT_LOG_TAG);

		derivedStream.print("DERIVED_TXN");
		auditStream.print("AUDIT_LOG");

		env.execute("Fee Derivation with Audit Log");
	}

	@SuppressWarnings("serial")
	public static class FeeDerivationProcessFunction extends ProcessFunction<RawTransaction, DerivedTransaction> {

		@Override
		public void processElement(RawTransaction raw, Context ctx, Collector<DerivedTransaction> out) {
			BigDecimal feeRate = "FEDWIRE".equalsIgnoreCase(raw.channel()) ? new BigDecimal("0.0100")
					: new BigDecimal("0.0010");

			BigDecimal fee = raw.amountUsd().multiply(feeRate).setScale(2, RoundingMode.HALF_UP);
			BigDecimal net = raw.amountUsd().subtract(fee);
			String derivationId = "DRV-" + UUID.randomUUID();

			DerivedTransaction derived = new DerivedTransaction(raw.txnId(), raw.accountId(), raw.amountUsd(), fee, net,
					derivationId);

			AuditDerivationLog auditEntry = new AuditDerivationLog("AUD-" + UUID.randomUUID(), derivationId,
					raw.txnId(), raw.accountId(), "US_CHANNEL_FEE_V1",
					"amountUsd=" + raw.amountUsd() + ",channel=" + raw.channel(),
					"feeUsd=" + fee + ",netAmountUsd=" + net, Instant.now());

			ctx.output(AUDIT_LOG_TAG, auditEntry);
			out.collect(derived);
		}
	}
}
