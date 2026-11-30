package com.example.batch.sample;

import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.batch.infrastructure.item.Chunk;
import org.springframework.batch.infrastructure.item.ItemWriter;

/**
 * Stands for an export to another system. With {@code simulateFailure}, that system
 * becomes unavailable on the second chunk. It logs a line per chunk, like an application
 * would: with the starter's correlation ids, these lines can be traced to their job and
 * step.
 */
public class ExportWriter implements ItemWriter<Person> {

	private static final Logger logger = LoggerFactory.getLogger(ExportWriter.class);

	private final boolean simulateFailure;

	private final AtomicInteger chunks = new AtomicInteger();

	private final AtomicInteger exported = new AtomicInteger();

	public ExportWriter(boolean simulateFailure) {
		this.simulateFailure = simulateFailure;
	}

	@Override
	public void write(Chunk<? extends Person> chunk) {
		if (this.simulateFailure && this.chunks.incrementAndGet() == 2) {
			throw new IllegalStateException("Export target unavailable");
		}
		this.exported.addAndGet(chunk.size());
		logger.info("Exported {} persons", chunk.size());
	}

	public int getExported() {
		return this.exported.get();
	}

}
