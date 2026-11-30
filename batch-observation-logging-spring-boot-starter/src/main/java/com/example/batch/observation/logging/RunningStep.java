package com.example.batch.observation.logging;

import java.util.concurrent.atomic.LongAdder;

/**
 * State of a running step execution: its correlation ids, and the time spent in its
 * item-level observations ({@code spring.batch.item.read}, {@code spring.batch.item.process},
 * {@code spring.batch.chunk.write}). Item-level observations can stop on several threads
 * at once (concurrent item processing), hence the {@link LongAdder}s.
 */
final class RunningStep {

	/** Correlation id of the step's job, {@code null} when correlation ids are off. */
	final String jobCorrelationId;

	/** Correlation id of the step, {@code null} when correlation ids are off. */
	final String stepCorrelationId;

	final Phase read = new Phase();

	final Phase process = new Phase();

	final Phase write = new Phase();

	RunningStep(String jobCorrelationId, String stepCorrelationId) {
		this.jobCorrelationId = jobCorrelationId;
		this.stepCorrelationId = stepCorrelationId;
	}

	boolean hasObservations() {
		return this.read.count() > 0 || this.process.count() > 0 || this.write.count() > 0;
	}

	static final class Phase {

		private final LongAdder count = new LongAdder();

		private final LongAdder totalNanos = new LongAdder();

		private final LongAdder errors = new LongAdder();

		void record(long durationNanos, boolean failed) {
			this.count.increment();
			if (durationNanos > 0) {
				this.totalNanos.add(durationNanos);
			}
			if (failed) {
				this.errors.increment();
			}
		}

		long count() {
			return this.count.sum();
		}

		long totalNanos() {
			return this.totalNanos.sum();
		}

		long errors() {
			return this.errors.sum();
		}

	}

}
