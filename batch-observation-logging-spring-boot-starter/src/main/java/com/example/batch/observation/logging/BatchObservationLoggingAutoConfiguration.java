package com.example.batch.observation.logging;

import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;

import org.springframework.batch.core.configuration.annotation.BatchObservabilityBeanPostProcessor;
import org.springframework.batch.core.step.AbstractStep;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Auto-configuration that logs Spring Batch executions from the Micrometer observations
 * Spring Batch emits, with the logger of {@link BatchObservationLoggingHandler}: one line
 * at INFO when a job or step starts, and one line when it ends, at INFO when completed,
 * ERROR when failed ({@code FAILED} or {@code UNKNOWN}) and WARN otherwise (e.g.
 * {@code STOPPED}).
 * <p>
 * The {@link BatchObservationLoggingHandler} bean is registered with the application's
 * {@link ObservationRegistry} by Spring Boot's {@code ObservationAutoConfiguration}.
 * Spring Batch's {@link BatchObservabilityBeanPostProcessor} gives that registry to the
 * job and step beans: it is registered by Spring Boot's
 * {@code BatchObservationAutoConfiguration}, by {@code @EnableBatchProcessing} or by
 * {@code DefaultBatchConfiguration}, and by this auto-configuration when none of them
 * did.
 * <p>
 * <strong>Only jobs and steps that are Spring beans are logged</strong>, and only those
 * extending {@code AbstractJob}/{@code AbstractStep}. Jobs and steps that are not beans
 * get no registry, emit no observation and are not logged, even when they fail. This
 * auto-configuration adds no instrumentation of its own. See
 * {@link BatchObservationLoggingHandler} for the full list.
 * <p>
 * It also puts a job and a step correlation id in the SLF4J MDC while jobs and steps run
 * (see {@link CorrelationIds}); turn that off with
 * {@code batch.observation-logging.correlation-ids.enabled=false}.
 * <p>
 * Disable everything with {@code batch.observation-logging.enabled=false}.
 */
@AutoConfiguration(afterName = { "org.springframework.boot.micrometer.observation.autoconfigure.ObservationAutoConfiguration",
		"org.springframework.boot.batch.autoconfigure.observation.BatchObservationAutoConfiguration" })
@ConditionalOnClass({ ObservationHandler.class, AbstractStep.class })
@ConditionalOnBooleanProperty(name = BatchObservationLoggingProperties.PREFIX + ".enabled", matchIfMissing = true)
@EnableConfigurationProperties(BatchObservationLoggingProperties.class)
public final class BatchObservationLoggingAutoConfiguration {

	@Bean
	@ConditionalOnMissingBean
	BatchObservationLoggingHandler batchObservationLoggingHandler(BatchObservationLoggingProperties properties) {
		return new BatchObservationLoggingHandler(properties.getCorrelationIds().isEnabled(),
				properties.getApplicationObservations().isEnabled(),
				properties.getApplicationObservations().getInclude());
	}

	/**
	 * Spring Batch's own post processor, for applications that use neither Spring
	 * Boot's batch module nor {@code @EnableBatchProcessing}/
	 * {@code DefaultBatchConfiguration}, which all register it.
	 */
	@Bean
	@ConditionalOnMissingBean
	static BatchObservabilityBeanPostProcessor batchObservationLoggingObservabilityBeanPostProcessor() {
		return new BatchObservabilityBeanPostProcessor();
	}

}
