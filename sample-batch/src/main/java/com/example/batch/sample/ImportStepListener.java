package com.example.batch.sample;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;

import org.springframework.batch.core.listener.StepExecutionListener;
import org.springframework.batch.core.step.StepExecution;

/**
 * Adds information to Spring Batch's own step observation with Micrometer's Observation
 * API: the name of the imported file, as the {@code person.file} key-value.
 * <p>
 * {@code beforeStep} is the right place: there, the current observation is the step's
 * ({@code spring.batch.step}). It is not in {@code afterStep}, where the current
 * observation is already the job's, nor in a reader, processor or writer, where it is the
 * item's.
 * <p>
 * What the logging starter does with this key-value (see docs/observation-api.md, "Using
 * Micrometer's Observation API"): <strong>nothing</strong>. It doesn't print it on the step's lines.
 * Other observation handlers see it: with Micrometer Tracing (e.g. to export with OTLP),
 * it becomes an attribute of the step's span. It is added as a high-cardinality key-value
 * so that it never becomes a tag of Spring Batch's step timer.
 */
public class ImportStepListener implements StepExecutionListener {

	private final ObservationRegistry observationRegistry;

	private final String file;

	public ImportStepListener(ObservationRegistry observationRegistry, String file) {
		this.observationRegistry = observationRegistry;
		this.file = file;
	}

	@Override
	public void beforeStep(StepExecution stepExecution) {
		Observation step = this.observationRegistry.getCurrentObservation();
		if (step != null) {
			step.highCardinalityKeyValue("person.file", this.file);
		}
	}

}
