package com.training.flink;

import java.sql.PreparedStatement;
import java.sql.Types;

import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcStatementBuilder;
import org.apache.flink.connector.jdbc.core.datastream.sink.JdbcSink;

import com.training.flink.Runner.Job;

public class FlinkPostgresDataStream extends Job {

	public record UserEvent(long userId, String email, String status) {}

	@Override
	public void run() throws Exception {
		String upsertSql = """
				INSERT INTO users (user_id, email, status)
				VALUES (?, ?, ?)
				ON CONFLICT (user_id)
				DO UPDATE SET
				    email = EXCLUDED.email,
				    status = EXCLUDED.status
				""";

		JdbcStatementBuilder<UserEvent> statementBuilder = (PreparedStatement ps, UserEvent event) -> {
			ps.setLong(1, event.userId());
			if (event.email() != null) {
				ps.setString(2, event.email());
			} else {
				ps.setNull(2, Types.VARCHAR);
			}
			ps.setString(3, event.status());
		};

		JdbcExecutionOptions executionOptions = JdbcExecutionOptions.builder().withBatchSize(1000)
				.withBatchIntervalMs(200) // Or flush every 200ms (prevents low-volume stalls)
				.withMaxRetries(3) // Retry transient DB/network blips
				.build();

		JdbcConnectionOptions connectionOptions = new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
				.withUrl("jdbc:postgresql://localhost:5432/mydb?reWriteBatchedInserts=true")
				.withDriverName("org.postgresql.Driver").withUsername("postgres").withPassword("Flink@123")
				.withConnectionCheckTimeoutSeconds(10).build();

		JdbcSink<UserEvent> postgresSink = JdbcSink.<UserEvent>builder().withQueryStatement(upsertSql, statementBuilder)
				.withExecutionOptions(executionOptions).buildAtLeastOnce(connectionOptions);

		env.fromData( //
				new UserEvent(101L, "training@example.com", "ACTIVE"), //
				new UserEvent(102L, "another@mail.com", "REJECTED"), //
				new UserEvent(103L, null, "PENDING")) //
				.sinkTo(postgresSink).name(name() + " Sink");
		env.execute("Flink " + name());
	}
}
