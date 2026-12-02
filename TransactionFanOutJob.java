package com.training.flink;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.*;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.training.flink.Runner.Job;
import com.training.flink.util.InOut;

public class TransactionFanOutJob extends Job {

	private static final BigDecimal CTR_THRESHOLD = new BigDecimal("10000.00");
	@SuppressWarnings("serial")
	private static final OutputTag<AlertEvent> AML_ALERT_TAG = new OutputTag<>("bsa-aml-alerts") {};

	public record WireTransaction(String txId, String accountId, String routingNumber, BigDecimal amount,
			Instant timestamp) {}

	public record AccountProfile(String accountId, String customerTier, String riskRating, boolean ofacCleared) {}

	public record EnrichedTransaction(WireTransaction tx, AccountProfile profile) {}

	public record LedgerPostingEvent(String txId, String accountId, String routingNumber, BigDecimal amount,
			String postingCode) {}

	public record AlertEvent(String txId, String accountId, BigDecimal amount, String reason,
			Instant flaggedAt) {}

	public interface AccountLookupClient {
		CompletableFuture<AccountProfile> findByAccountId(String accountId);

		void close();
	}

	@Override
	public void run() throws Exception {
		env.enableCheckpointing(10_000L);

		KafkaSource<String> source = InOut.kafkaSource("fanout1");

		DataStream<WireTransaction> parsedStream = env
				.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-wire-source").map(new WireEventParser())
				.name("parse-wire-events");

		DataStream<EnrichedTransaction> enrichedStream = AsyncDataStream
				.unorderedWait(parsedStream, new DatabaseEnrichmentFunction(), 2_000L, TimeUnit.MILLISECONDS, 256)
				.name("enrich-with-account-db");

		SingleOutputStreamOperator<LedgerPostingEvent> ledgerStream = enrichedStream.process(new FanOutProcessor())
				.name("fan-out-ledger-and-aml");

		DataStream<AlertEvent> amlAlertStream = ledgerStream.getSideOutput(AML_ALERT_TAG);

		ledgerStream.print("LEDGER");
		amlAlertStream.print("AML_ALERT");

		env.execute("Wire Enrichment & Fan-Out");
	}

	@SuppressWarnings("serial")
	public static class WireEventParser implements MapFunction<String, WireTransaction> {
		private transient ObjectMapper mapper;

		@Override
		public WireTransaction map(String rawJson) throws Exception {
			if (mapper == null) { mapper = new ObjectMapper().findAndRegisterModules(); }
			var node = mapper.readTree(rawJson);
			return new WireTransaction(node.get("txId").asText(), node.get("accountId").asText(),
					node.get("routingNumber").asText(), new BigDecimal(node.get("amount").asText()),
					Instant.parse(node.get("timestamp").asText()));
		}
	}

	@SuppressWarnings("serial")
	public static class DatabaseEnrichmentFunction extends RichAsyncFunction<WireTransaction, EnrichedTransaction> {
		private transient ExecutorService dbExecutor;
		private transient AccountLookupClient dbClient;

		@Override
		public void open(OpenContext openContext) {
			dbExecutor = Executors.newFixedThreadPool(32);
			dbClient = createAccountClient(dbExecutor);
		}

		@Override
		public void asyncInvoke(WireTransaction tx, ResultFuture<EnrichedTransaction> resultFuture) {
			dbClient.findByAccountId(tx.accountId()).whenComplete((profile, throwable) -> {
				if (throwable != null) { resultFuture.completeExceptionally(throwable); return; }
				resultFuture.complete(List.of(new EnrichedTransaction(tx, profile)));
			});
		}

		@Override
		public void timeout(WireTransaction tx, ResultFuture<EnrichedTransaction> resultFuture) {
			resultFuture.completeExceptionally(new TimeoutException("DB lookup timed out for txId=" + tx.txId()));
		}

		@Override
		public void close() {
			if (dbClient != null) { dbClient.close(); }
			if (dbExecutor != null) { dbExecutor.shutdown(); }
		}

		private static AccountLookupClient createAccountClient(ExecutorService executor) {
			return new AccountLookupClient() {
				@Override
				public CompletableFuture<AccountProfile> findByAccountId(String accountId) {
					return CompletableFuture
							.supplyAsync(() -> new AccountProfile(accountId, "COMMERCIAL", "MEDIUM", true), executor);
				}

				@Override
				public void close() {}
			};
		}
	}

	@SuppressWarnings("serial")
	public static class FanOutProcessor extends ProcessFunction<EnrichedTransaction, LedgerPostingEvent> {

		@Override
		public void processElement(EnrichedTransaction enriched, Context ctx, Collector<LedgerPostingEvent> out) {
			WireTransaction tx = enriched.tx();
			AccountProfile profile = enriched.profile();

			String postingCode = "COMMERCIAL".equals(profile.customerTier()) ? "WIRE_COM_DR" : "WIRE_RET_DR";
			out.collect(
					new LedgerPostingEvent(tx.txId(), tx.accountId(), tx.routingNumber(), tx.amount(), postingCode));

			boolean exceedsCtr = tx.amount().compareTo(CTR_THRESHOLD) >= 0;
			boolean highRiskOrHold = !profile.ofacCleared() || "HIGH".equals(profile.riskRating());

			if (exceedsCtr || highRiskOrHold) {
				String reason = exceedsCtr ? "CTR_THRESHOLD_10K_PLUS" : "RISK_OR_OFAC_REVIEW";
				ctx.output(AML_ALERT_TAG,
						new AlertEvent(tx.txId(), tx.accountId(), tx.amount(), reason, Instant.now()));
			}
		}
	}
}
