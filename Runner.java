package com.training.flink;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import com.training.flink.table.TableAPI;

public class Runner {

	public static void main(String[] args) throws Exception {
		Job[] jobs = { //
				new KafkaWordCount() //
		};

		for (Job job : jobs) {
			try {
				System.out.println("\n\nRunning: " + job.getClass().getName());
				job.run();
			} catch (Exception e) {
				e.printStackTrace();
			}
		}
	}

	public abstract static class Job {
		public final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

		public abstract void run() throws Exception;

		public String name() { return this.getClass().getName(); }
	}
}
