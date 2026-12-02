package com.training.flink;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStream;

import com.training.flink.Runner.Job;

public class BatchFileJob extends Job {

	@Override
	public void run() throws Exception {
		env.setRuntimeMode(RuntimeExecutionMode.BATCH);

		FileSource<String> source = FileSource
				.forRecordStreamFormat(new TextLineInputFormat(), new Path("file:///work/flink/jars/list.txt")).build();

		DataStream<String> lines = env.fromSource(source, WatermarkStrategy.noWatermarks(), "batch-file-source");

		DataStream<String> counts = lines.filter(line -> !line.isBlank()).map(line -> Tuple2.of(line.trim(), 1))
				.returns(Types.TUPLE(Types.STRING, Types.INT)).keyBy(t -> t.f0).sum(1).map(t -> t.f0 + "," + t.f1);

		FileSink<String> sink = FileSink
				.forRowFormat(new Path("file:///work/flink/jars/list.output"), new SimpleStringEncoder<String>("UTF-8")).build();
		counts.sinkTo(sink);

		env.execute("Batch " + name());
	}
}
