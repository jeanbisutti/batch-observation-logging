package com.example.batch.sample;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.batch.infrastructure.item.Chunk;
import org.springframework.batch.infrastructure.item.ItemWriter;

/**
 * Stores the imported persons, and instruments that work with Micrometer's Observation
 * API: each chunk is stored inside an observation of the application, named
 * {@code person.store}. With Micrometer, this is how code creates a span: the
 * observation becomes a span once Micrometer Tracing is on the classpath (e.g. to export
 * with OTLP), with no change to this code.
 * <p>
 * <strong>Today</strong>, without tracing, the logging starter logs each one with a line
 * when it ends (see docs/observation-api.md):
 *
 * <pre>
 * Batch observation ended: job=personImportJob step=importPersons observation=person.store parent=spring.batch.chunk.write duration=0.521ms store=in-memory persons=4
 * </pre>
 *
 * <ul>
 * <li>its parent is Spring Batch's {@code spring.batch.chunk.write} observation, because a
 * writer runs inside it; its time is also part of the step's {@code writeTime};</li>
 * <li>its key-values, the future span attributes, are printed as {@code key=value};</li>
 * <li>the {@code Stored ... persons} line logged inside it carries the job and step
 * correlation ids.</li>
 * </ul>
 * <strong>With Micrometer Tracing</strong>, it becomes a span, child of the chunk write
 * span, with {@code store} and {@code persons} as attributes; with metrics, a timer named
 * {@code person.store} tagged with its low-cardinality key-values. The starter's line
 * doesn't change; it can be turned off with
 * {@code batch.observation-logging.application-observations.enabled=false}.
 */
public class PersonStoreWriter implements ItemWriter<Person> {

	private static final Logger logger = LoggerFactory.getLogger(PersonStoreWriter.class);

	private final PersonStore store;

	private final ObservationRegistry observationRegistry;

	public PersonStoreWriter(PersonStore store, ObservationRegistry observationRegistry) {
		this.store = store;
		this.observationRegistry = observationRegistry;
	}

	@Override
	public void write(Chunk<? extends Person> chunk) {
		Observation.createNotStarted("person.store", this.observationRegistry)
			// low cardinality: a few possible values; becomes a metric tag
			.lowCardinalityKeyValue("store", "in-memory")
			// high cardinality: any value; on spans only, never a metric tag
			.highCardinalityKeyValue("persons", String.valueOf(chunk.size()))
			// starts the observation, runs the code in its scope, records an error if the
			// code throws, and stops it
			.observe(() -> {
				this.store.saveAll(chunk.getItems());
				logger.info("Stored {} persons", chunk.size());
			});
	}

}
