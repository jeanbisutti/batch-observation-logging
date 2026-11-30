package com.example.batch.observation.logging;

import io.micrometer.observation.Observation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.configuration.annotation.BatchObservabilityBeanPostProcessor;
import org.springframework.batch.core.configuration.annotation.EnableBatchProcessing;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.batch.autoconfigure.BatchAutoConfiguration;
import org.springframework.boot.batch.autoconfigure.observation.BatchObservationAutoConfiguration;
import org.springframework.boot.micrometer.observation.autoconfigure.ObservationAutoConfiguration;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

import static com.example.batch.observation.logging.BatchObservationLoggingIntegrationTests.DURATION;
import static com.example.batch.observation.logging.BatchObservationLoggingIntegrationTests.ID;
import static com.example.batch.observation.logging.BatchObservationLoggingIntegrationTests.loggedLines;
import static com.example.batch.observation.logging.BatchObservationLoggingIntegrationTests.message;
import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(OutputCaptureExtension.class)
class BatchObservationLoggingAutoConfigurationTests {

	/** An application that uses Spring Boot's batch module, like spring-boot-starter-batch. */
	private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
		.withConfiguration(AutoConfigurations.of(ObservationAutoConfiguration.class, BatchAutoConfiguration.class,
				BatchObservationAutoConfiguration.class, BatchObservationLoggingAutoConfiguration.class))
		.withUserConfiguration(TestJobs.SuccessThenFailureJobConfiguration.class);

	@Test
	void logsByDefault(CapturedOutput output) {
		this.contextRunner.run((context) -> {
			// Spring Boot registers Spring Batch's post processor, the starter does not add one
			assertThat(context).hasSingleBean(BatchObservationLoggingHandler.class)
				.hasBean("batchObservabilityBeanPostProcessor")
				.doesNotHaveBean("batchObservationLoggingObservabilityBeanPostProcessor");
			assertThat(run(context, "sampleJob").getStatus()).isEqualTo(BatchStatus.FAILED);
			assertThat(loggedLines(output, "sampleJob")).hasSize(6);
		});
	}

	@Test
	void canBeDisabled(CapturedOutput output) {
		this.contextRunner.withPropertyValues("batch.observation-logging.enabled=false").run((context) -> {
			assertThat(context).doesNotHaveBean(BatchObservationLoggingHandler.class);
			assertThat(run(context, "sampleJob").getStatus()).isEqualTo(BatchStatus.FAILED);
			assertThat(loggedLines(output, "sampleJob")).isEmpty();
		});
	}

	@Test
	void showsNoTimeForPhasesWhoseObservationsAreDisabled(CapturedOutput output) {
		// disables spring.batch.item.read and spring.batch.item.process, not spring.batch.chunk.write
		this.contextRunner.withPropertyValues("management.observations.enable.spring.batch.item=false").run((context) -> {
			run(context, "sampleJob");
			assertThat(loggedLines(output, "sampleJob").stream().map(BatchObservationLoggingIntegrationTests::message))
				.filteredOn((line) -> line.startsWith("Batch step ended: job=sampleJob step=importStep "))
				.singleElement()
				.satisfies((line) -> assertThat(line).matches(".* readCount=5 .* readTime=n/a readCalls=0"
						+ " processTime=n/a processCalls=0 writeTime=" + DURATION + " writeCalls=3"));
		});
	}

	@Test
	void backsOffWhenTheApplicationDefinesItsOwnHandler() {
		this.contextRunner.withUserConfiguration(CustomHandlerConfiguration.class).run((context) -> {
			assertThat(context).hasSingleBean(BatchObservationLoggingHandler.class)
				.hasBean("customBatchObservationLoggingHandler");
		});
	}

	@Test
	void neverFailsABatchWhenLoggingFails(CapturedOutput output) {
		this.contextRunner.withUserConfiguration(FailingHandlerConfiguration.class).run((context) -> {
			assertThat(run(context, "sampleJob").getStatus()).isEqualTo(BatchStatus.FAILED);
			assertThat(context.getBean(JobOperator.class)).isNotNull();
			assertThat(output.getOut()).containsOnlyOnce("(further errors are logged at DEBUG level)");
		});
	}

	@Test
	void logsWithEnableBatchProcessingAndWithoutSpringBootBatchModule(CapturedOutput output) {
		new ApplicationContextRunner()
			.withConfiguration(AutoConfigurations.of(ObservationAutoConfiguration.class,
					BatchObservationLoggingAutoConfiguration.class))
			.withUserConfiguration(EnableBatchProcessingConfiguration.class)
			.run((context) -> {
				// the one registered by @EnableBatchProcessing
				assertThat(context).hasSingleBean(BatchObservabilityBeanPostProcessor.class)
					.doesNotHaveBean("batchObservationLoggingObservabilityBeanPostProcessor");
				assertThat(run(context, "sampleJob").getStatus()).isEqualTo(BatchStatus.FAILED);
				assertThat(loggedLines(output, "sampleJob")).hasSize(6);
			});
	}

	@Test
	void registersSpringBatchObservabilityWhenNothingElseDoes() {
		new ApplicationContextRunner()
			.withConfiguration(AutoConfigurations.of(ObservationAutoConfiguration.class,
					BatchObservationLoggingAutoConfiguration.class))
			.run((context) -> assertThat(context).hasSingleBean(BatchObservabilityBeanPostProcessor.class)
				.hasBean("batchObservationLoggingObservabilityBeanPostProcessor"));
	}

	@Test
	void putsTheCorrelationIdsInTheMdcWhileJobsAndStepsRun() {
		this.contextRunner.withUserConfiguration(TestJobs.MdcCaptureJobConfiguration.class).run((context) -> {
			assertThat(run(context, "mdcJob").getStatus()).isEqualTo(BatchStatus.COMPLETED);
			TestJobs.MdcCaptureJobConfiguration.Captured captured = context
				.getBean(TestJobs.MdcCaptureJobConfiguration.Captured.class);
			assertThat(captured.jobIdInJobListener).matches(ID);
			assertThat(captured.stepIdInJobListener).isNull();
			assertThat(captured.jobIdInStep).isEqualTo(captured.jobIdInJobListener);
			assertThat(captured.stepIdInStep).matches(ID);
			assertThat(captured.jobIdInAfterJob).isEqualTo(captured.jobIdInJobListener);
			assertThat(MDC.get(CorrelationIds.JOB_KEY)).isNull();
			assertThat(MDC.get(CorrelationIds.STEP_KEY)).isNull();
		});
	}

	@Test
	void correlationIdsCanBeTurnedOff(CapturedOutput output) {
		this.contextRunner.withUserConfiguration(TestJobs.MdcCaptureJobConfiguration.class)
			.withPropertyValues("batch.observation-logging.correlation-ids.enabled=false")
			.run((context) -> {
				assertThat(run(context, "mdcJob").getStatus()).isEqualTo(BatchStatus.COMPLETED);
				TestJobs.MdcCaptureJobConfiguration.Captured captured = context
					.getBean(TestJobs.MdcCaptureJobConfiguration.Captured.class);
				assertThat(captured.jobIdInJobListener).isNull();
				assertThat(captured.jobIdInStep).isNull();
				assertThat(captured.stepIdInStep).isNull();
				// the lines are still logged, without correlation ids
				assertThat(loggedLines(output, "mdcJob")).hasSize(4)
					.noneMatch((line) -> line.contains("CorrelationId="));
			});
	}

	@Test
	void keepsTheCorrelationIdsWhenTheStarterLinesAreTurnedOff(CapturedOutput output) {
		ch.qos.logback.classic.Logger logger = (ch.qos.logback.classic.Logger) LoggerFactory
			.getLogger(BatchObservationLoggingHandler.class);
		ch.qos.logback.classic.Level level = logger.getLevel();
		logger.setLevel(ch.qos.logback.classic.Level.OFF);
		try {
			this.contextRunner.withUserConfiguration(TestJobs.MdcCaptureJobConfiguration.class).run((context) -> {
				assertThat(run(context, "mdcJob").getStatus()).isEqualTo(BatchStatus.COMPLETED);
				TestJobs.MdcCaptureJobConfiguration.Captured captured = context
					.getBean(TestJobs.MdcCaptureJobConfiguration.Captured.class);
				assertThat(captured.jobIdInStep).matches(ID);
				assertThat(captured.stepIdInStep).matches(ID);
				assertThat(loggedLines(output, "mdcJob")).isEmpty();
			});
		}
		finally {
			logger.setLevel(level);
		}
	}

	@Test
	void applicationObservationsCanBeTurnedOff(CapturedOutput output) {
		this.contextRunner.withUserConfiguration(TestJobs.ObservationApiJobConfiguration.class)
			.withPropertyValues("batch.observation-logging.application-observations.enabled=false")
			.run((context) -> {
				assertThat(run(context, "observationApiJob").getStatus()).isEqualTo(BatchStatus.COMPLETED);
				assertThat(output).doesNotContain("Batch observation ended");
				// the job and step lines are still logged
				assertThat(loggedLines(output, "observationApiJob")).hasSize(8);
			});
	}

	@Test
	void applicationObservationsCanBeFilteredByName(CapturedOutput output) {
		this.contextRunner.withUserConfiguration(TestJobs.ObservationApiJobConfiguration.class)
			.withPropertyValues("batch.observation-logging.application-observations.include=test.render*,test.notify,test.conv*")
			.run((context) -> {
				assertThat(run(context, "observationApiJob").getStatus()).isEqualTo(BatchStatus.COMPLETED);
				assertThat(output.getAll().lines().filter((line) -> line.contains("Batch observation ended: ")))
					// test.convention: matched on the name its convention gives it when it starts
					.hasSize(3 + 4 + 1 + 1)
					.allMatch((line) -> line.matches(".* observation=test\\.(render|render\\.async|notify|convention) .*"));
			});
	}

	private static JobExecution run(AssertableApplicationContext context, String jobName) throws Exception {
		return context.getBean(JobOperator.class)
			.start(context.getBean(jobName, Job.class),
					new JobParametersBuilder().addLong("run", System.nanoTime()).toJobParameters());
	}

	@Configuration(proxyBeanMethods = false)
	@EnableBatchProcessing
	@Import(TestJobs.SuccessThenFailureJobConfiguration.class)
	static class EnableBatchProcessingConfiguration {

	}

	@Configuration(proxyBeanMethods = false)
	static class CustomHandlerConfiguration {

		@Bean
		BatchObservationLoggingHandler customBatchObservationLoggingHandler() {
			return new BatchObservationLoggingHandler();
		}

	}

	/** A handler whose logging fails on every observation stop. */
	@Configuration(proxyBeanMethods = false)
	static class FailingHandlerConfiguration {

		@Bean
		BatchObservationLoggingHandler failingBatchObservationLoggingHandler() {
			return new BatchObservationLoggingHandler() {

				@Override
				public void onStart(Observation.Context context) {
					// a wrong start time makes the duration computation fail
					context.put(BatchObservationLoggingHandler.class.getName() + ".startNanos", "not a number");
				}

			};
		}

	}

}
