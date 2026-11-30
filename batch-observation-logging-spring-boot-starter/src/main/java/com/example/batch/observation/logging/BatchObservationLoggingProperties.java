package com.example.batch.observation.logging;

import java.util.ArrayList;
import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration properties of the batch observation logging starter.
 */
@ConfigurationProperties(prefix = BatchObservationLoggingProperties.PREFIX)
public class BatchObservationLoggingProperties {

	/**
	 * Prefix of the properties of this starter.
	 */
	public static final String PREFIX = "batch.observation-logging";

	/**
	 * Whether to log Spring Batch job and step executions from the observations Spring
	 * Batch emits, with the logger
	 * 'com.example.batch.observation.logging.BatchObservationLoggingHandler': one line at
	 * INFO when a job or step starts, and one line when it ends, at INFO when completed,
	 * ERROR when failed, WARN otherwise (e.g. stopped). Only the jobs and steps that Spring
	 * Batch observes are logged, i.e. job and step beans: steps built inline in a job
	 * definition are not. The observations the application creates while a job runs get a
	 * line each as well (see 'application-observations'). Disabling
	 * the Spring Batch observations themselves (e.g. with
	 * 'management.observations.enable.spring.batch=false') also stops the logs; to drop
	 * the Spring Batch meters but keep the logs, use
	 * 'management.metrics.enable.spring.batch=false' instead. Setting it to false also
	 * turns off the correlation ids.
	 */
	private boolean enabled = true;

	private final CorrelationIdsProperties correlationIds = new CorrelationIdsProperties();

	private final ApplicationObservationsProperties applicationObservations = new ApplicationObservationsProperties();

	public boolean isEnabled() {
		return this.enabled;
	}

	public void setEnabled(boolean enabled) {
		this.enabled = enabled;
	}

	public CorrelationIdsProperties getCorrelationIds() {
		return this.correlationIds;
	}

	public ApplicationObservationsProperties getApplicationObservations() {
		return this.applicationObservations;
	}

	/**
	 * Observations the application creates with Micrometer's Observation API while a job
	 * runs: the ones that become spans once Micrometer Tracing is on.
	 */
	public static class ApplicationObservationsProperties {

		/**
		 * Whether to log the observations the application creates while a job runs (in a
		 * listener, a tasklet, a reader, a processor, a writer...), the ones Micrometer
		 * Tracing turns into spans: one line each, 'Batch observation ended', when it
		 * stops, with its name, job, step, parent, duration, key-values and failure; at
		 * INFO, or ERROR when it recorded an error. This includes the observations of the
		 * instrumented libraries the application calls (e.g. HTTP clients), and can mean
		 * one line per item. The job and step lines are not affected.
		 */
		private boolean enabled = true;

		/**
		 * Names of the application observations to log, with '*' wildcards, e.g.
		 * 'person.*'. All of them when empty.
		 */
		private List<String> include = new ArrayList<>();

		public boolean isEnabled() {
			return this.enabled;
		}

		public void setEnabled(boolean enabled) {
			this.enabled = enabled;
		}

		public List<String> getInclude() {
			return this.include;
		}

		public void setInclude(List<String> include) {
			this.include = include;
		}

	}

	/**
	 * Correlation ids put in the SLF4J MDC while jobs and steps run.
	 */
	public static class CorrelationIdsProperties {

		/**
		 * Whether to put a generated job correlation id ('jobCorrelationId') and step
		 * correlation id ('stepCorrelationId') in the SLF4J MDC of the thread running a job
		 * or a step, so that every line logged meanwhile carries them (Spring Batch's,
		 * the application's and the starter's). Structured logs include MDC values. For
		 * the console, set 'logging.pattern.correlation' to
		 * '[%X{jobCorrelationId:-},%X{stepCorrelationId:-}]' followed by a space; in a
		 * .properties file, writing that space as a unicode escape keeps editors that strip
		 * trailing whitespace from removing it (see docs/correlation-ids.md).
		 */
		private boolean enabled = true;

		public boolean isEnabled() {
			return this.enabled;
		}

		public void setEnabled(boolean enabled) {
			this.enabled = enabled;
		}

	}

}
