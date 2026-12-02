package com.training.flink.exercise;

import static org.apache.flink.table.api.Expressions.*;

import java.time.Instant;

import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import com.training.flink.Runner.Job;

public class TableEntityExample extends Job {

	public static record Employee(String emp_name, Integer salary, Instant join_time) {};

	public static record User(String name, Integer score, Instant event_time) {}

	@Override
	public void run() {
		StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);

		Table user = tableEnv.fromDataStream( //
				env.fromData(new User("User", 1, Instant.now())), Schema.newBuilder().build());
		tableEnv.createTemporaryView("_user", user);

		Table employee = tableEnv.fromDataStream( //
				env.fromData(new Employee("User", 1000, Instant.MIN)), Schema.newBuilder().build());
		tableEnv.createTemporaryView("_employee", employee);

		Table result = user.join(employee). //
				where($("name").isEqual($("emp_name"))) //
				.select($("name"), $("salary")); //
		result.execute().print();
	}
}
