package com.example.batch.observation.logging;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.micrometer.common.KeyValues;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationConvention;
import io.micrometer.observation.ObservationRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.job.builder.FlowBuilder;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.job.flow.Flow;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.job.parameters.RunIdIncrementer;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.batch.core.listener.JobExecutionListener;
import org.springframework.batch.core.listener.StepExecutionListener;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.scope.context.StepSynchronizationManager;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.infrastructure.item.Chunk;
import org.springframework.batch.infrastructure.item.ExecutionContext;
import org.springframework.batch.infrastructure.item.ItemStream;
import org.springframework.batch.infrastructure.item.ItemStreamException;
import org.springframework.batch.infrastructure.item.ItemStreamReader;
import org.springframework.batch.infrastructure.item.ItemWriter;
import org.springframework.batch.infrastructure.item.ItemProcessor;
import org.springframework.batch.infrastructure.item.ItemReader;
import org.springframework.batch.infrastructure.item.support.ListItemReader;
import org.springframework.batch.infrastructure.item.support.ListItemWriter;
import org.springframework.batch.infrastructure.repeat.RepeatStatus;
import org.springframework.batch.infrastructure.support.transaction.ResourcelessTransactionManager;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Jobs used by the tests. None of them references the starter: the logging must come
 * from the observations Spring Batch emits.
 */
final class TestJobs {

	private TestJobs() {
	}

	private static final PlatformTransactionManager TRANSACTION_MANAGER = new ResourcelessTransactionManager();

	/**
	 * A job whose first step succeeds and whose second step fails. Both steps are beans
	 * built with the chunk-oriented step API of Spring Batch 6.
	 */
	@Configuration(proxyBeanMethods = false)
	static class SuccessThenFailureJobConfiguration {

		@Bean
		Job sampleJob(JobRepository jobRepository, Step importStep, Step failingStep) {
			return new JobBuilder("sampleJob", jobRepository).start(importStep).next(failingStep).build();
		}

		/** 5 items read, "c" filtered out, 4 written, in chunks of 2. */
		@Bean
		Step importStep(JobRepository jobRepository) {
			return new StepBuilder("importStep", jobRepository).<String, String>chunk(2)
				.transactionManager(TRANSACTION_MANAGER)
				.reader(new ListItemReader<>(List.of("a", "b", "c", "d", "e")))
				.processor(item -> "c".equals(item) ? null : item.toUpperCase())
				.writer(new ListItemWriter<>())
				.build();
		}

		/** The first chunk is written, processing the third item fails. */
		@Bean
		Step failingStep(JobRepository jobRepository) {
			ItemProcessor<String, String> processor = item -> {
				if ("item-3".equals(item)) {
					throw new IllegalStateException("Boom on " + item);
				}
				return item;
			};
			return new StepBuilder("failingStep", jobRepository).<String, String>chunk(2)
				.transactionManager(TRANSACTION_MANAGER)
				.reader(new ListItemReader<>(List.of("item-1", "item-2", "item-3", "item-4")))
				.processor(processor)
				.writer(new ListItemWriter<>())
				.build();
		}

	}

	/** A job whose only step uses the deprecated chunk(size, transactionManager) API. */
	@Configuration(proxyBeanMethods = false)
	static class LegacyChunkJobConfiguration {

		@Bean
		Job legacyChunkJob(JobRepository jobRepository, Step legacyChunkStep) {
			return new JobBuilder("legacyChunkJob", jobRepository).start(legacyChunkStep).build();
		}

		@Bean
		@SuppressWarnings("removal")
		Step legacyChunkStep(JobRepository jobRepository) {
			return new StepBuilder("legacyChunkStep", jobRepository).<String, String>chunk(2, TRANSACTION_MANAGER)
				.reader(new ListItemReader<>(List.of("x", "y", "z")))
				.processor(String::toUpperCase)
				.writer(new ListItemWriter<>())
				.build();
		}

	}

	/**
	 * A job bean whose steps are built inline: they are not beans, so Spring Batch gives
	 * them no observation registry and they emit no observation.
	 */
	@Configuration(proxyBeanMethods = false)
	static class InlineStepsJobConfiguration {

		@Bean
		Job inlineStepsJob(JobRepository jobRepository) {
			Step chunkStep = new StepBuilder("inlineChunkStep", jobRepository).<String, String>chunk(10)
				.transactionManager(TRANSACTION_MANAGER)
				.reader(new ListItemReader<>(List.of("1", "2", "3")))
				.writer(new ListItemWriter<>())
				.build();
			Step taskletStep = new StepBuilder("inlineTaskletStep", jobRepository)
				.tasklet((contribution, chunkContext) -> RepeatStatus.FINISHED, TRANSACTION_MANAGER)
				.build();
			return new JobBuilder("inlineStepsJob", jobRepository).start(chunkStep).next(taskletStep).build();
		}

	}

	/**
	 * A job bean whose step is built inline, but given the observation registry in its
	 * builder: the workaround the README documents for steps that are not beans.
	 */
	@Configuration(proxyBeanMethods = false)
	static class InlineStepWithRegistryJobConfiguration {

		@Bean
		Job inlineStepWithRegistryJob(JobRepository jobRepository, ObservationRegistry observationRegistry) {
			Step step = new StepBuilder("inlineStepWithRegistry", jobRepository).<String, String>chunk(10)
				.transactionManager(TRANSACTION_MANAGER)
				.reader(new ListItemReader<>(List.of("1", "2", "3")))
				.writer(new ListItemWriter<>())
				.observationRegistry(observationRegistry)
				.build();
			return new JobBuilder("inlineStepWithRegistryJob", jobRepository).start(step).build();
		}

	}

	/**
	 * A job bean that calls the @Bean method of its step directly. With
	 * proxyBeanMethods = false, that call returns a new instance, which is not the bean.
	 */
	@Configuration(proxyBeanMethods = false)
	static class DirectCallJobConfiguration {

		@Bean
		Job directCallJob(JobRepository jobRepository) {
			return new JobBuilder("directCallJob", jobRepository).start(directCallStep(jobRepository)).build();
		}

		@Bean
		Step directCallStep(JobRepository jobRepository) {
			return new StepBuilder("directCallStep", jobRepository)
				.tasklet((contribution, chunkContext) -> RepeatStatus.FINISHED, TRANSACTION_MANAGER)
				.build();
		}

	}

	/** A chunk-oriented step that processes items concurrently on other threads. */
	@Configuration(proxyBeanMethods = false)
	static class ConcurrentJobConfiguration {

		@Bean
		Job concurrentJob(JobRepository jobRepository, Step concurrentStep) {
			return new JobBuilder("concurrentJob", jobRepository).start(concurrentStep).build();
		}

		@Bean
		Step concurrentStep(JobRepository jobRepository) {
			return new StepBuilder("concurrentStep", jobRepository).<String, String>chunk(3)
				.transactionManager(TRANSACTION_MANAGER)
				.reader(new ListItemReader<>(List.of("a", "b", "c", "d", "e", "f", "g")))
				.processor(String::toUpperCase)
				.writer(new ListItemWriter<>())
				.taskExecutor(new SimpleAsyncTaskExecutor("concurrent-step-"))
				.build();
		}

	}

	/** A partitioned job: 2 partitions of 3 items. */
	@Configuration(proxyBeanMethods = false)
	static class PartitionedJobConfiguration {

		@Bean
		Job partitionedJob(JobRepository jobRepository, Step partitionManager) {
			return new JobBuilder("partitionedJob", jobRepository).start(partitionManager).build();
		}

		@Bean
		Step partitionManager(JobRepository jobRepository, Step partitionWorker) {
			return new StepBuilder("partitionManager", jobRepository).partitioner("partitionWorker", gridSize -> {
				Map<String, ExecutionContext> partitions = new HashMap<>();
				for (int i = 0; i < gridSize; i++) {
					ExecutionContext context = new ExecutionContext();
					context.putString("partition", "p" + i);
					partitions.put("partition" + i, context);
				}
				return partitions;
			}).step(partitionWorker).gridSize(2).build();
		}

		@Bean
		Step partitionWorker(JobRepository jobRepository, ListItemReader<String> partitionReader) {
			return new StepBuilder("partitionWorker", jobRepository).<String, String>chunk(2)
				.transactionManager(TRANSACTION_MANAGER)
				.reader(partitionReader)
				.writer(new ListItemWriter<>())
				.build();
		}

		@Bean
		@StepScope
		ListItemReader<String> partitionReader(@Value("#{stepExecutionContext['partition']}") String partition) {
			return new ListItemReader<>(List.of(partition + "-1", partition + "-2", partition + "-3"));
		}

	}

	/** Two steps running at the same time, in the two flows of a split. */
	@Configuration(proxyBeanMethods = false)
	static class SplitJobConfiguration {

		@Bean
		Job splitJob(JobRepository jobRepository, Step splitStepA, Step splitStepB) {
			Flow flowA = new FlowBuilder<Flow>("flowA").start(splitStepA).build();
			Flow flowB = new FlowBuilder<Flow>("flowB").start(splitStepB).build();
			return new JobBuilder("splitJob", jobRepository).start(flowA)
				.split(new SimpleAsyncTaskExecutor("split-"))
				.add(flowB)
				.end()
				.build();
		}

		@Bean
		Step splitStepA(JobRepository jobRepository, ListItemReader<String> splitReaderA) {
			return splitStep("splitStepA", jobRepository, splitReaderA);
		}

		@Bean
		Step splitStepB(JobRepository jobRepository, ListItemReader<String> splitReaderB) {
			return splitStep("splitStepB", jobRepository, splitReaderB);
		}

		/** Step scoped: a new reader for each run, as several tests run the job. */
		@Bean
		@StepScope
		ListItemReader<String> splitReaderA() {
			return new ListItemReader<>(List.of("a1", "a2", "a3", "a4"));
		}

		@Bean
		@StepScope
		ListItemReader<String> splitReaderB() {
			return new ListItemReader<>(List.of("b1", "b2"));
		}

		private static Step splitStep(String name, JobRepository jobRepository, ListItemReader<String> reader) {
			return new StepBuilder(name, jobRepository).<String, String>chunk(10)
				.transactionManager(TRANSACTION_MANAGER)
				.reader(reader)
				.writer(new ListItemWriter<>())
				.build();
		}

	}

	/**
	 * A job whose step runs another job. The default (resourceless) job repository gives
	 * the same id, 1, to the executions of both jobs.
	 */
	@Configuration(proxyBeanMethods = false)
	static class JobStepJobConfiguration {

		@Bean
		Job parentJob(JobRepository jobRepository, Step childJobStep) {
			return new JobBuilder("parentJob", jobRepository).start(childJobStep).build();
		}

		@Bean
		Step childJobStep(JobRepository jobRepository, Job childJob, JobOperator jobOperator) {
			return new StepBuilder("childJobStep", jobRepository).job(childJob).operator(jobOperator).build();
		}

		@Bean
		Job childJob(JobRepository jobRepository, Step childStep) {
			return new JobBuilder("childJob", jobRepository).start(childStep).build();
		}

		@Bean
		Step childStep(JobRepository jobRepository) {
			return new StepBuilder("childStep", jobRepository).<String, String>chunk(10)
				.transactionManager(TRANSACTION_MANAGER)
				.reader(new ListItemReader<>(List.of("c1", "c2")))
				.writer(new ListItemWriter<>())
				.build();
		}

	}

	/**
	 * A job whose reader, processor, writer and step listener log lines, as an application
	 * would: on the step's thread for the first step, on other threads for the processor of
	 * the second one.
	 */
	@Configuration(proxyBeanMethods = false)
	static class CorrelatedJobConfiguration {

		private static final Logger APPLICATION_LOGGER = LoggerFactory
			.getLogger("com.example.batch.observation.logging.TestApplicationCode");

		@Bean
		Job correlatedJob(JobRepository jobRepository, Step correlatedStep, Step correlatedConcurrentStep) {
			return new JobBuilder("correlatedJob", jobRepository).start(correlatedStep)
				.next(correlatedConcurrentStep)
				.build();
		}

		@Bean
		Step correlatedStep(JobRepository jobRepository) {
			ListItemReader<String> items = new ListItemReader<>(List.of("a", "b", "c"));
			ItemReader<String> reader = () -> {
				String item = items.read();
				if (item != null) {
					APPLICATION_LOGGER.info("Reading {}", item);
				}
				return item;
			};
			return new StepBuilder("correlatedStep", jobRepository).<String, String>chunk(2)
				.transactionManager(TRANSACTION_MANAGER)
				.reader(reader)
				.processor(CorrelatedJobConfiguration::process)
				.writer(new ClosingWriter())
				.listener(new StepExecutionListener() {

					@Override
					public void beforeStep(StepExecution stepExecution) {
						APPLICATION_LOGGER.info("Before step");
					}

					@Override
					public ExitStatus afterStep(StepExecution stepExecution) {
						APPLICATION_LOGGER.info("After step");
						return null;
					}

				})
				.build();
		}

		/** A writer that logs when Spring Batch closes it, after the step observation. */
		static final class ClosingWriter implements ItemWriter<String>, ItemStream {

			@Override
			public void write(Chunk<? extends String> chunk) {
			}

			@Override
			public void close() {
				APPLICATION_LOGGER.info("Closing writer");
			}

		}

		@Bean
		Step correlatedConcurrentStep(JobRepository jobRepository) {
			return new StepBuilder("correlatedConcurrentStep", jobRepository).<String, String>chunk(3)
				.transactionManager(TRANSACTION_MANAGER)
				.reader(new ListItemReader<>(List.of("d", "e", "f", "g")))
				.processor(CorrelatedJobConfiguration::process)
				.writer(new ListItemWriter<>())
				.taskExecutor(new SimpleAsyncTaskExecutor("correlated-"))
				.build();
		}

		private static String process(String item) {
			APPLICATION_LOGGER.info("Processing {}", item);
			return item;
		}

	}

	/** A job that records the correlation ids found in the MDC by its listener and step. */
	@Configuration(proxyBeanMethods = false)
	static class MdcCaptureJobConfiguration {

		static final class Captured {

			volatile String jobIdInJobListener;

			volatile String stepIdInJobListener;

			volatile String jobIdInAfterJob;

			volatile String jobIdInStep;

			volatile String stepIdInStep;

		}

		@Bean
		Captured captured() {
			return new Captured();
		}

		@Bean
		Job mdcJob(JobRepository jobRepository, Step mdcStep, Captured captured) {
			return new JobBuilder("mdcJob", jobRepository).listener(new JobExecutionListener() {

				@Override
				public void beforeJob(JobExecution jobExecution) {
					captured.jobIdInJobListener = MDC.get(CorrelationIds.JOB_KEY);
					captured.stepIdInJobListener = MDC.get(CorrelationIds.STEP_KEY);
				}

				@Override
				public void afterJob(JobExecution jobExecution) {
					// after the job observation stops, still inside the launch
					captured.jobIdInAfterJob = MDC.get(CorrelationIds.JOB_KEY);
				}

			}).start(mdcStep).build();
		}

		@Bean
		Step mdcStep(JobRepository jobRepository, Captured captured) {
			return new StepBuilder("mdcStep", jobRepository).tasklet((contribution, chunkContext) -> {
				captured.jobIdInStep = MDC.get(CorrelationIds.JOB_KEY);
				captured.stepIdInStep = MDC.get(CorrelationIds.STEP_KEY);
				return RepeatStatus.FINISHED;
			}, TRANSACTION_MANAGER).build();
		}

	}

	/** A flow step whose inner step is a bean. */
	@Configuration(proxyBeanMethods = false)
	static class FlowStepJobConfiguration {

		@Bean
		Job flowStepJob(JobRepository jobRepository, Step outerFlowStep) {
			return new JobBuilder("flowStepJob", jobRepository).start(outerFlowStep).build();
		}

		@Bean
		Step outerFlowStep(JobRepository jobRepository, Step innerStep) {
			Flow flow = new FlowBuilder<Flow>("innerFlow").start(innerStep).build();
			return new StepBuilder("outerFlowStep", jobRepository).flow(flow).build();
		}

		@Bean
		Step innerStep(JobRepository jobRepository) {
			return new StepBuilder("innerStep", jobRepository).<String, String>chunk(10)
				.transactionManager(TRANSACTION_MANAGER)
				.reader(new ListItemReader<>(List.of("i1", "i2")))
				.writer(new ListItemWriter<>())
				.build();
		}

	}

	/**
	 * A job with two step beans that Spring Batch does not observe on Spring Batch 6.1:
	 * one with an explicit NOOP observation registry, one that does not extend
	 * AbstractStep.
	 */
	@Configuration(proxyBeanMethods = false)
	static class UnobservedStepsJobConfiguration {

		@Bean
		Job unobservedStepsJob(JobRepository jobRepository, Step noopRegistryStep, Step customStep) {
			return new JobBuilder("unobservedStepsJob", jobRepository).start(noopRegistryStep).next(customStep).build();
		}

		@Bean
		Step noopRegistryStep(JobRepository jobRepository) {
			return new StepBuilder("noopRegistryStep", jobRepository)
				.tasklet((contribution, chunkContext) -> RepeatStatus.FINISHED, TRANSACTION_MANAGER)
				.observationRegistry(ObservationRegistry.NOOP)
				.build();
		}

		@Bean
		Step customStep() {
			return new Step() {

				@Override
				public String getName() {
					return "customStep";
				}

				@Override
				public void execute(StepExecution stepExecution) {
					stepExecution.setStatus(BatchStatus.COMPLETED);
					stepExecution.setExitStatus(ExitStatus.COMPLETED);
				}

			};
		}

	}

	/**
	 * Steps that fail before their work starts, so before Spring Batch records their step
	 * type: one in its beforeStep listener, one opening its reader.
	 */
	@Configuration(proxyBeanMethods = false)
	static class EarlyFailureJobsConfiguration {

		@Bean
		Job beforeStepFailureJob(JobRepository jobRepository, Step beforeStepFailingStep) {
			return new JobBuilder("beforeStepFailureJob", jobRepository).start(beforeStepFailingStep).build();
		}

		@Bean
		Step beforeStepFailingStep(JobRepository jobRepository) {
			return new StepBuilder("beforeStepFailingStep", jobRepository)
				.tasklet((contribution, chunkContext) -> RepeatStatus.FINISHED, TRANSACTION_MANAGER)
				.listener(new StepExecutionListener() {

					@Override
					public void beforeStep(StepExecution stepExecution) {
						throw new IllegalStateException("Boom in beforeStep");
					}

				})
				.build();
		}

		@Bean
		Job openFailureJob(JobRepository jobRepository, Step openFailingStep) {
			return new JobBuilder("openFailureJob", jobRepository).start(openFailingStep).build();
		}

		@Bean
		Step openFailingStep(JobRepository jobRepository) {
			ItemStreamReader<String> reader = new ItemStreamReader<>() {

				@Override
				public void open(ExecutionContext executionContext) {
					throw new ItemStreamException("Input file not found");
				}

				@Override
				public String read() {
					return null;
				}

			};
			return new StepBuilder("openFailingStep", jobRepository).<String, String>chunk(10)
				.transactionManager(TRANSACTION_MANAGER)
				.reader(reader)
				.writer(new ListItemWriter<>())
				.build();
		}

	}

	/**
	 * A job whose afterJob listener starts another job with startNextInstance, which
	 * Spring Batch runs while the first job's launch is still open.
	 */
	@Configuration(proxyBeanMethods = false)
	static class ChainedJobConfiguration {

		@Bean
		Job outerJob(JobRepository jobRepository, Step outerStep, Job chainedJob,
				ObjectProvider<JobOperator> jobOperator) {
			return new JobBuilder("outerJob", jobRepository).listener(new JobExecutionListener() {

				@Override
				public void afterJob(JobExecution jobExecution) {
					jobOperator.getObject().startNextInstance(chainedJob);
				}

			}).start(outerStep).build();
		}

		@Bean
		Step outerStep(JobRepository jobRepository) {
			return new StepBuilder("outerStep", jobRepository)
				.tasklet((contribution, chunkContext) -> RepeatStatus.FINISHED, TRANSACTION_MANAGER)
				.build();
		}

		@Bean
		Job chainedJob(JobRepository jobRepository, Step chainedStep, ObservationRegistry registry) {
			return new JobBuilder("chainedJob", jobRepository).incrementer(new RunIdIncrementer())
				.listener(new JobExecutionListener() {

					@Override
					public void afterJob(JobExecution jobExecution) {
						Observation.createNotStarted("test.chained.afterJob", registry).observe(() -> {
						});
					}

				})
				.start(chainedStep)
				.build();
		}

		@Bean
		Step chainedStep(JobRepository jobRepository) {
			return new StepBuilder("chainedStep", jobRepository)
				.tasklet((contribution, chunkContext) -> RepeatStatus.FINISHED, TRANSACTION_MANAGER)
				.build();
		}

	}

	/**
	 * A job instrumented with Micrometer's Observation API, as an application would: it
	 * creates observations of its own (the ones that become spans with Micrometer Tracing)
	 * in a job listener, a tasklet, and processors on the step's thread and on other
	 * threads; it records which observation is the current one in each kind of code; and
	 * it adds a key-value to Spring Batch's step observation.
	 */
	@Configuration(proxyBeanMethods = false)
	static class ObservationApiJobConfiguration {

		private static final Logger APPLICATION_LOGGER = LoggerFactory
			.getLogger("com.example.batch.observation.logging.TestApplicationCode");

		/** The current observation seen by each kind of code. */
		static final Map<String, String> CURRENT = new ConcurrentHashMap<>();

		@Bean
		Job observationApiJob(JobRepository jobRepository, Step observationApiTasklet, Step observationApiChunk,
				Step observationApiConcurrentChunk, ObservationRegistry registry) {
			return new JobBuilder("observationApiJob", jobRepository).listener(new JobExecutionListener() {

				@Override
				public void beforeJob(JobExecution jobExecution) {
					CURRENT.put("beforeJob", current(registry));
					// an observation of the job, outside of any step
					Observation.createNotStarted("test.prepare", registry).observe(() -> {
					});
				}

				@Override
				public void afterJob(JobExecution jobExecution) {
					CURRENT.put("afterJob", current(registry));
					// after the job's observation has stopped
					Observation.createNotStarted("test.report", registry).observe(() -> {
					});
				}

			}).start(observationApiTasklet).next(observationApiChunk).next(observationApiConcurrentChunk).build();
		}

		@Bean
		Step observationApiTasklet(JobRepository jobRepository, ObservationRegistry registry) {
			return new StepBuilder("observationApiTasklet", jobRepository).tasklet((contribution, chunkContext) -> {
				CURRENT.put("tasklet", current(registry));
				// a key-value on Spring Batch's step observation: not printed by the starter
				registry.getCurrentObservation().highCardinalityKeyValue("recipients", "250");
				// an observation named by an ObservationConvention, as Spring's RestClient
				// creates them: its name is only known when it starts
				Observation.createNotStarted(new TestConvention(), Observation.Context::new, registry).observe(() -> {
				});
				// an observation that starts here and stops on another thread
				Observation handoff = Observation.start("test.handoff", registry);
				CompletableFuture.runAsync(handoff::stop).join();
				// an observation that fails, the failure being handled by the tasklet
				try {
					Observation.createNotStarted("test.notify", registry).observe(() -> {
						throw new IllegalStateException("Mail server down");
					});
				}
				catch (IllegalStateException ex) {
					// handled: the step goes on
				}
				return RepeatStatus.FINISHED;
			}, TRANSACTION_MANAGER).build();
		}

		@Bean
		Step observationApiChunk(JobRepository jobRepository, ObservationRegistry registry) {
			ListItemReader<String> items = new ListItemReader<>(List.of("a", "b", "c"));
			ItemReader<String> reader = () -> {
				CURRENT.put("reader", current(registry));
				return Observation.createNotStarted("test.read", registry).observe(items::read);
			};
			ItemProcessor<String, String> processor = (item) -> {
				CURRENT.put("processor", current(registry));
				// an observation of the application, 20 ms per item, with a nested one
				Observation.createNotStarted("test.render", registry)
					.lowCardinalityKeyValue("format", "pdf")
					.highCardinalityKeyValue("item", item)
					.observe(() -> {
						APPLICATION_LOGGER.info("Rendering {}", item);
						Observation.createNotStarted("test.font", registry).observe(() -> sleep(20));
					});
				return item;
			};
			ItemWriter<String> writer = (chunk) -> CURRENT.put("writer", current(registry));
			return new StepBuilder("observationApiChunk", jobRepository).<String, String>chunk(10)
				.transactionManager(TRANSACTION_MANAGER)
				.reader(reader)
				.processor(processor)
				.writer(writer)
				.listener(new StepExecutionListener() {

					@Override
					public void beforeStep(StepExecution stepExecution) {
						CURRENT.put("beforeStep", current(registry));
						Observation.createNotStarted("test.open", registry).observe(() -> {
						});
					}

					@Override
					public ExitStatus afterStep(StepExecution stepExecution) {
						CURRENT.put("afterStep", current(registry));
						// the job's observation is the current one, the step still runs
						Observation.createNotStarted("test.verify", registry).observe(() -> {
						});
						return null;
					}

				})
				.build();
		}

		/** Items processed on other threads, each in an observation of the application. */
		@Bean
		Step observationApiConcurrentChunk(JobRepository jobRepository, ObservationRegistry registry) {
			ItemProcessor<String, String> processor = (item) -> {
				Observation.createNotStarted("test.render.async", registry)
					.observe(() -> APPLICATION_LOGGER.info("Rendering {} on {}", item, Thread.currentThread().getName()));
				return item;
			};
			return new StepBuilder("observationApiConcurrentChunk", jobRepository).<String, String>chunk(4)
				.transactionManager(TRANSACTION_MANAGER)
				.reader(new ListItemReader<>(List.of("d", "e", "f", "g")))
				.processor(processor)
				.writer(new ListItemWriter<>())
				.taskExecutor(new SimpleAsyncTaskExecutor("observation-api-"))
				.build();
		}

		/** Names the observations it is used for, as library instrumentation does. */
		static final class TestConvention implements ObservationConvention<Observation.Context> {

			@Override
			public String getName() {
				return "test.convention";
			}

			@Override
			public KeyValues getLowCardinalityKeyValues(Observation.Context context) {
				return KeyValues.of("kind", "convention");
			}

			@Override
			public boolean supportsContext(Observation.Context context) {
				return true;
			}

		}

		private static String current(ObservationRegistry registry) {
			Observation observation = registry.getCurrentObservation();
			return (observation != null) ? observation.getContextView().getName() : "none";
		}

		private static void sleep(long millis) {
			try {
				Thread.sleep(millis);
			}
			catch (InterruptedException ex) {
				Thread.currentThread().interrupt();
			}
		}

	}

	/**
	 * Observations of the application in steps that run inside other steps on the same
	 * thread, a partition worker and the step of a FlowStep, whose afterStep listeners and
	 * item streams' close() run once their own observation's scope is closed; and in the
	 * afterJob listener of a job run by a job step.
	 */
	@Configuration(proxyBeanMethods = false)
	static class NestedObservationJobConfiguration {

		@Bean
		Job nestedObservationJob(JobRepository jobRepository, Step nestedManager, Step nestedFlowStep,
				Step nestedJobStep, Job nestedStartedJob, ObjectProvider<JobOperator> jobOperator) {
			return new JobBuilder("nestedObservationJob", jobRepository).listener(new JobExecutionListener() {

				@Override
				public void afterJob(JobExecution jobExecution) {
					// another job, launched with its own launch observation
					try {
						jobOperator.getObject()
							.start(nestedStartedJob,
									new JobParametersBuilder().addLong("run", System.nanoTime()).toJobParameters());
					}
					catch (Exception ex) {
						throw new IllegalStateException(ex);
					}
				}

			}).start(nestedManager).next(nestedFlowStep).next(nestedJobStep).build();
		}

		@Bean
		Job nestedStartedJob(JobRepository jobRepository, Step nestedStartedStep, ObservationRegistry registry) {
			return new JobBuilder("nestedStartedJob", jobRepository).listener(new JobExecutionListener() {

				@Override
				public void afterJob(JobExecution jobExecution) {
					observe("test.started.afterJob", registry);
				}

			}).start(nestedStartedStep).build();
		}

		@Bean
		Step nestedStartedStep(JobRepository jobRepository) {
			return new StepBuilder("nestedStartedStep", jobRepository)
				.tasklet((contribution, chunkContext) -> RepeatStatus.FINISHED, TRANSACTION_MANAGER)
				.build();
		}

		/** One partition, run on the manager's thread (the default task executor). */
		@Bean
		Step nestedManager(JobRepository jobRepository, Step nestedWorker) {
			return new StepBuilder("nestedManager", jobRepository)
				.partitioner("nestedWorker", (gridSize) -> Map.of("p0", new ExecutionContext()))
				.step(nestedWorker)
				.build();
		}

		@Bean
		Step nestedWorker(JobRepository jobRepository, ObservationRegistry registry) {
			return observedTaskletStep("nestedWorker", "test.worker", jobRepository, registry);
		}

		@Bean
		Step nestedFlowStep(JobRepository jobRepository, Step nestedInner) {
			Flow flow = new FlowBuilder<Flow>("nestedFlow").start(nestedInner).build();
			return new StepBuilder("nestedFlowStep", jobRepository).flow(flow).build();
		}

		@Bean
		Step nestedInner(JobRepository jobRepository, ObservationRegistry registry) {
			return observedTaskletStep("nestedInner", "test.inner", jobRepository, registry);
		}

		@Bean
		Step nestedJobStep(JobRepository jobRepository, Job nestedChildJob, JobOperator jobOperator) {
			return new StepBuilder("nestedJobStep", jobRepository).job(nestedChildJob).operator(jobOperator).build();
		}

		@Bean
		Job nestedChildJob(JobRepository jobRepository, Step nestedChildStep, ObservationRegistry registry) {
			return new JobBuilder("nestedChildJob", jobRepository).listener(new JobExecutionListener() {

				@Override
				public void afterJob(JobExecution jobExecution) {
					observe("test.child.afterJob", registry);
				}

			}).start(nestedChildStep).build();
		}

		@Bean
		Step nestedChildStep(JobRepository jobRepository) {
			return new StepBuilder("nestedChildStep", jobRepository)
				.tasklet((contribution, chunkContext) -> RepeatStatus.FINISHED, TRANSACTION_MANAGER)
				.build();
		}

		/** A tasklet step whose afterStep listener and item stream's close() create an observation. */
		private static Step observedTaskletStep(String name, String prefix, JobRepository jobRepository,
				ObservationRegistry registry) {
			return new StepBuilder(name, jobRepository)
				.tasklet((contribution, chunkContext) -> RepeatStatus.FINISHED, TRANSACTION_MANAGER)
				.stream(new ItemStream() {

					@Override
					public void close() {
						observe(prefix + ".close", registry);
					}

				})
				.listener(new StepExecutionListener() {

					@Override
					public ExitStatus afterStep(StepExecution stepExecution) {
						observe(prefix + ".afterStep", registry);
						return null;
					}

				})
				.build();
		}

		private static void observe(String name, ObservationRegistry registry) {
			Observation.createNotStarted(name, registry).observe(() -> {
			});
		}

	}

	/** A tasklet step bean. */
	@Configuration(proxyBeanMethods = false)
	static class TaskletJobConfiguration {

		@Bean
		Job reportJob(JobRepository jobRepository, Step publishReport) {
			return new JobBuilder("reportJob", jobRepository).start(publishReport).build();
		}

		@Bean
		Step publishReport(JobRepository jobRepository) {
			return new StepBuilder("publishReport", jobRepository)
				.tasklet((contribution, chunkContext) -> RepeatStatus.FINISHED, TRANSACTION_MANAGER)
				.build();
		}

	}

	/** A fault-tolerant step that skips the item its processor rejects. */
	@Configuration(proxyBeanMethods = false)
	static class SkippingJobConfiguration {

		@Bean
		Job skippingJob(JobRepository jobRepository, Step skippingStep) {
			return new JobBuilder("skippingJob", jobRepository).start(skippingStep).build();
		}

		@Bean
		Step skippingStep(JobRepository jobRepository) {
			ItemProcessor<String, String> processor = item -> {
				if (item.startsWith("bad")) {
					throw new IllegalArgumentException("Invalid item " + item);
				}
				return item;
			};
			return new StepBuilder("skippingStep", jobRepository).<String, String>chunk(10)
				.transactionManager(TRANSACTION_MANAGER)
				.reader(new ListItemReader<>(List.of("a", "bad-1", "c", "d")))
				.processor(processor)
				.writer(new ListItemWriter<>())
				.faultTolerant()
				.skip(IllegalArgumentException.class)
				.skipLimit(5)
				.build();
		}

	}

	/** A job with a slow step, to stop it while it runs. */
	@Configuration(proxyBeanMethods = false)
	static class StoppableJobConfiguration {

		/** Lets the test wait for the step to run, and gives it the job execution. */
		static final class Running {

			final CountDownLatch started = new CountDownLatch(1);

			final AtomicReference<JobExecution> jobExecution = new AtomicReference<>();

		}

		@Bean
		Running running() {
			return new Running();
		}

		@Bean
		Job stoppableJob(JobRepository jobRepository, Step slowStep) {
			return new JobBuilder("stoppableJob", jobRepository).start(slowStep).build();
		}

		@Bean
		Step slowStep(JobRepository jobRepository, Running running) {
			AtomicInteger remaining = new AtomicInteger(1000);
			ItemReader<String> reader = () -> {
				if (running.jobExecution.get() == null) {
					running.jobExecution.set(StepSynchronizationManager.getContext().getStepExecution().getJobExecution());
					running.started.countDown();
				}
				Thread.sleep(10);
				return (remaining.decrementAndGet() >= 0) ? "item" : null;
			};
			return new StepBuilder("slowStep", jobRepository).<String, String>chunk(1)
				.transactionManager(TRANSACTION_MANAGER)
				.reader(reader)
				.writer(new ListItemWriter<>())
				.build();
		}

	}

}
