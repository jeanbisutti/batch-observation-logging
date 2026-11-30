package com.example.batch.observation.logging;

import java.util.HexFormat;
import java.util.concurrent.ThreadLocalRandom;

import org.slf4j.MDC;

/**
 * The correlation ids the starter puts in the SLF4J MDC, so that every line logged while a
 * job or a step runs carries them: Spring Batch's lines, the application's lines and the
 * starter's lines.
 */
public final class CorrelationIds {

	/** MDC key of the correlation id of the running job execution. */
	public static final String JOB_KEY = "jobCorrelationId";

	/** MDC key of the correlation id of the running step execution. */
	public static final String STEP_KEY = "stepCorrelationId";

	private CorrelationIds() {
	}

	/**
	 * Generates a correlation id: 16 random hexadecimal characters.
	 * @return a new correlation id
	 */
	static String generate() {
		return HexFormat.of().toHexDigits(ThreadLocalRandom.current().nextLong());
	}

	/**
	 * Takes a snapshot of the correlation ids of the current thread, to restore them later.
	 * @return the snapshot
	 */
	static Snapshot snapshot() {
		return new Snapshot(MDC.get(JOB_KEY), MDC.get(STEP_KEY));
	}

	/**
	 * Sets the correlation ids of the current thread.
	 * @param jobCorrelationId the job correlation id, {@code null} to remove it
	 * @param stepCorrelationId the step correlation id, {@code null} to remove it
	 */
	static void set(String jobCorrelationId, String stepCorrelationId) {
		put(JOB_KEY, jobCorrelationId);
		put(STEP_KEY, stepCorrelationId);
	}

	private static void put(String key, String value) {
		if (value != null) {
			MDC.put(key, value);
		}
		else {
			MDC.remove(key);
		}
	}

	/**
	 * Correlation ids of a thread at some point.
	 * @param jobCorrelationId the job correlation id, or {@code null}
	 * @param stepCorrelationId the step correlation id, or {@code null}
	 */
	record Snapshot(String jobCorrelationId, String stepCorrelationId) {

		void restore() {
			set(this.jobCorrelationId, this.stepCorrelationId);
		}

	}

}
