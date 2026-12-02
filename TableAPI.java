package com.training.flink.exercise;

import org.apache.flink.connector.datagen.table.DataGenConnectorOptions;
import org.apache.flink.table.api.*;

import com.training.flink.Runner.Job;

public class TableAPI extends Job {

	@Override
	public void run() {
		TableEnvironment table = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
		table.fromValues(1).execute().print();
		table.sqlQuery("SELECT 1").execute().print();

		table.createTemporaryTable("SourceTable", //
				TableDescriptor.forConnector("datagen")
						.schema(Schema.newBuilder().column("f0", DataTypes.STRING()).build())
						.option(DataGenConnectorOptions.ROWS_PER_SECOND, 100L).build());

		table.executeSql(
				"CREATE TEMPORARY TABLE SinkTable WITH ('connector' = 'blackhole') LIKE SourceTable (EXCLUDING OPTIONS) ");

		table.sqlQuery("SELECT * FROM SourceTable").execute().print();
		table.from("SourceTable").insertInto("SinkTable").execute().print();
	}
}
