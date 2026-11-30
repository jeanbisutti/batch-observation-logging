package com.example.batch.observation.logging;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.slf4j.MDC;

import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.job.parameters.JobParameters;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobInstanceAlreadyCompleteException;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.AbstractStep;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.infrastructure.repeat.RepeatStatus;
import org.springframework.batch.infrastructure.support.transaction.ResourcelessTransactionManager;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.Import;
import org.springframework.util.ClassUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

/**
 * Runs real jobs in a Spring Boot application that only adds the starter, and asserts
 * the log lines: for each job and step, one start line at INFO and one end line at INFO
 * when completed, ERROR when failed and WARN when stopped.
 */
@SpringBootTest(properties = { "spring.batch.job.enabled=false",
		"logging.pattern.correlation=[%X{jobCorrelationId:-},%X{stepCorrelationId:-}] " })
@ExtendWith(OutputCaptureExtension.class)
class BatchObservationLoggingIntegrationTests {

	/** A duration as formatted by the starter: 0.042ms, 12.500ms, 3.250s, 2m5.000s... */
	static final String DURATION = "(?:\\d+\\.\\d{3}ms|(?:\\d+h)?(?:\\d+m)?\\d+\\.\\d{3}s)";

	/** A correlation id: 16 hexadecimal characters. */
	static final String ID = "[0-9a-f]{16}";

	private static final AtomicLong RUN = new AtomicLong();

	@SpringBootConfiguration
	@EnableAutoConfiguration
	@Import({ TestJobs.SuccessThenFailureJobConfiguration.class, TestJobs.LegacyChunkJobConfiguration.class,
			TestJobs.InlineStepsJobConfiguration.class, TestJobs.ConcurrentJobConfiguration.class,
			TestJobs.PartitionedJobConfiguration.class, TestJobs.SplitJobConfiguration.class,
			TestJobs.JobStepJobConfiguration.class, TestJobs.SkippingJobConfiguration.class,
			TestJobs.TaskletJobConfiguration.class, TestJobs.StoppableJobConfiguration.class,
			TestJobs.FlowStepJobConfiguration.class, TestJobs.UnobservedStepsJobConfiguration.class,
			TestJobs.InlineStepWithRegistryJobConfiguration.class, TestJobs.DirectCallJobConfiguration.class,
			TestJobs.CorrelatedJobConfiguration.class, TestJobs.EarlyFailureJobsConfiguration.class,
			TestJobs.ChainedJobConfiguration.class, TestJobs.ObservationApiJobConfiguration.class,
			TestJobs.NestedObservationJobConfiguration.class })
	static class TestApplication {

	}

	@Autowired
	private JobOperator jobOperator;

	@Test
	void logsTheStartAndTheEndOfEachJobAndStepForASuccessfulAndAFailingStep(
			@Qualifier("sampleJob") @Autowired Job job, CapturedOutput output) throws Exception {
		JobExecution execution = run(job);
		assertThat(execution.getStatus()).isEqualTo(BatchStatus.FAILED);
		long jobInstanceId = execution.getJobInstance().getId();
		long jobExecutionId = execution.getId();
		long importStepId = stepExecution(execution, "importStep").getId();
		long failingStepId = stepExecution(execution, "failingStep").getId();

		// a start line and an end line per job and per step, in order: none per item
		List<String> lines = handlerLines(output);
		assertThat(lines).hasSize(6).isEqualTo(loggedLines(output, "sampleJob"));

		assertThat(lines.get(0)).contains(" INFO ");
		assertThat(message(lines.get(0))).matches("Batch job started: job=sampleJob jobInstanceId=" + jobInstanceId
				+ " jobExecutionId=" + jobExecutionId + " jobCorrelationId=" + ID);

		assertThat(lines.get(1)).contains(" INFO ");
		assertThat(message(lines.get(1))).matches("Batch step started: job=sampleJob step=importStep jobExecutionId="
				+ jobExecutionId + " stepExecutionId=" + importStepId + " stepCorrelationId=" + ID);

		assertThat(lines.get(2)).contains(" INFO ");
		assertThat(message(lines.get(2))).matches("Batch step ended: job=sampleJob step=importStep jobExecutionId="
				+ jobExecutionId + " stepExecutionId=" + importStepId
				+ " status=COMPLETED exitCode=COMPLETED duration=" + DURATION
				+ " readCount=5 filterCount=1 writeCount=4 readSkipCount=0 processSkipCount=0 writeSkipCount=0"
				+ " commitCount=3 rollbackCount=0 readTime=" + DURATION + " readCalls=6 processTime=" + DURATION
				+ " processCalls=5 writeTime=" + DURATION + " writeCalls=3");

		assertThat(lines.get(3)).contains(" INFO ");
		assertThat(message(lines.get(3))).matches("Batch step started: job=sampleJob step=failingStep jobExecutionId="
				+ jobExecutionId + " stepExecutionId=" + failingStepId + " stepCorrelationId=" + ID);

		assertThat(lines.get(4)).contains(" ERROR ");
		assertThat(message(lines.get(4))).matches("Batch step ended: job=sampleJob step=failingStep jobExecutionId="
				+ jobExecutionId + " stepExecutionId=" + failingStepId + " status=FAILED exitCode=FAILED duration="
				+ DURATION
				+ " readCount=4 filterCount=0 writeCount=2 readSkipCount=0 processSkipCount=0 writeSkipCount=0"
				+ " commitCount=1 rollbackCount=1 readTime=" + DURATION + " readCalls=4 processTime=" + DURATION
				+ " processCalls=3 processErrors=1 writeTime=" + DURATION + " writeCalls=1"
				+ " failure=\".*; root cause: java\\.lang\\.IllegalStateException: Boom on item-3\"");

		// Spring Batch's error line for the failing step carries the job and step ids
		String jobId = correlationId(output, "Batch job started: job=sampleJob ", "jobCorrelationId");
		String failingStepCorrelationId = correlationId(output, "Batch step started: job=sampleJob step=failingStep ",
				"stepCorrelationId");
		assertThat(lines(output, "Encountered an error executing step failingStep")).singleElement()
			.satisfies((line) -> assertThat(correlation(line))
				.isEqualTo("[" + jobId + "," + failingStepCorrelationId + "]"));

		assertThat(lines.get(5)).contains(" ERROR ");
		assertThat(message(lines.get(5))).matches("Batch job ended: job=sampleJob jobInstanceId=" + jobInstanceId
				+ " jobExecutionId=" + jobExecutionId + " status=FAILED exitCode=FAILED duration=" + DURATION
				+ " steps=2 failedStep=failingStep"
				+ " failure=\".*; root cause: java\\.lang\\.IllegalStateException: Boom on item-3\"");
	}

	@Test
	void logsCountsWithoutTimingsForALegacyChunkStep(@Qualifier("legacyChunkJob") @Autowired Job job,
			CapturedOutput output) throws Exception {
		JobExecution execution = run(job);
		assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

		List<String> lines = endLines(output, 2);
		assertThat(handlerLines(output)).allSatisfy((line) -> assertThat(line).contains(" INFO "));
		assertThat(message(lines.get(0)))
			.matches("Batch step ended: job=legacyChunkJob step=legacyChunkStep jobExecutionId=\\d+ stepExecutionId=\\d+"
					+ " status=COMPLETED exitCode=COMPLETED duration=" + DURATION
					+ " readCount=3 filterCount=0 writeCount=3 readSkipCount=0 processSkipCount=0 writeSkipCount=0"
					+ " commitCount=\\d+ rollbackCount=0 itemTimings=n/a reason=\"chunk step built with the deprecated"
					+ " chunk\\(size, transactionManager\\) API, which emits no item-level observations\"");
		assertThat(message(lines.get(1))).matches("Batch job ended: job=legacyChunkJob jobInstanceId=\\d+ jobExecutionId=\\d+"
				+ " status=COMPLETED exitCode=COMPLETED duration=" + DURATION + " steps=1");
	}

	@Test
	void logsCountsWithoutTimingsForATaskletStep(@Qualifier("reportJob") @Autowired Job job, CapturedOutput output)
			throws Exception {
		JobExecution execution = run(job);
		assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

		List<String> lines = endLines(output, 2);
		assertThat(message(lines.get(0))).matches("Batch step ended: job=reportJob step=publishReport"
				+ " jobExecutionId=\\d+ stepExecutionId=\\d+ status=COMPLETED exitCode=COMPLETED duration=" + DURATION
				+ " readCount=0 filterCount=0 writeCount=0 readSkipCount=0 processSkipCount=0 writeSkipCount=0"
				+ " commitCount=1 rollbackCount=0 itemTimings=n/a"
				+ " reason=\"tasklet step, which emits no item-level observations\"");
	}

	@Test
	void logsOnlyTheJobLinesWhenTheStepsAreNotBeans(@Qualifier("inlineStepsJob") @Autowired Job job,
			CapturedOutput output) throws Exception {
		JobExecution execution = run(job);
		assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

		// steps built inline in the job definition get no observation registry from
		// Spring Batch, so they emit no observation
		List<String> lines = handlerLines(output);
		assertThat(lines).hasSize(2);
		assertThat(message(lines.get(0)))
			.matches("Batch job started: job=inlineStepsJob jobInstanceId=\\d+ jobExecutionId=\\d+ jobCorrelationId=" + ID);
		assertThat(message(lines.get(1))).matches("Batch job ended: job=inlineStepsJob jobInstanceId=\\d+"
				+ " jobExecutionId=\\d+ status=COMPLETED exitCode=COMPLETED duration=" + DURATION + " steps=2");
	}

	@Test
	void logsAStepThatIsNotABeanWhenItsBuilderIsGivenTheRegistry(
			@Qualifier("inlineStepWithRegistryJob") @Autowired Job job, CapturedOutput output) throws Exception {
		JobExecution execution = run(job);
		assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

		List<String> lines = endLines(output, 2);
		assertThat(message(lines.get(0))).matches("Batch step ended: job=inlineStepWithRegistryJob"
				+ " step=inlineStepWithRegistry .* readCount=3 .* readTime=" + DURATION + " readCalls=4 processTime="
				+ DURATION + " processCalls=3 writeTime=" + DURATION + " writeCalls=1");
	}

	@Test
	void logsNothingForAStepThatIsACopyOfABeanMadeByCallingItsBeanMethodDirectly(
			@Qualifier("directCallJob") @Autowired Job job, CapturedOutput output) throws Exception {
		JobExecution execution = run(job);
		assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

		// proxyBeanMethods = false: the job runs a new instance of the step, not the bean
		List<String> lines = endLines(output, 1);
		assertThat(message(lines.get(0))).matches("Batch job ended: job=directCallJob .* status=COMPLETED .* steps=1");
	}

	@Test
	void logsAStepBeanRunByAJobThatIsNotABeanWithoutJobLines(@Qualifier("publishReport") @Autowired Step stepBean,
			@Autowired JobRepository jobRepository, CapturedOutput output) throws Exception {
		Job programmaticJob = new JobBuilder("programmaticJob", jobRepository).start(stepBean).build();
		JobExecution execution = run(programmaticJob);
		assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

		// the step is a bean: logged; the job is not: no job lines
		List<String> lines = endLines(output, 1);
		assertThat(startLines(output)).singleElement()
			.satisfies((line) -> assertThat(line).matches("Batch step started: job=programmaticJob step=publishReport"
					+ " jobExecutionId=" + execution.getId() + " stepExecutionId="
					+ stepExecution(execution, "publishReport").getId() + " stepCorrelationId=" + ID));
		assertThat(message(lines.get(0))).startsWith("Batch step ended: job=programmaticJob step=publishReport ");
	}

	@Test
	void attributesItemsProcessedOnOtherThreadsToTheirStep(@Qualifier("concurrentJob") @Autowired Job job,
			CapturedOutput output) throws Exception {
		JobExecution execution = run(job);
		assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

		List<String> lines = endLines(output, 2);
		assertThat(message(lines.get(0))).matches("Batch step ended: job=concurrentJob step=concurrentStep .*"
				+ " readCount=7 filterCount=0 writeCount=7 .* readTime=" + DURATION + " readCalls=8 processTime="
				+ DURATION + " processCalls=7 writeTime=" + DURATION + " writeCalls=3");
	}

	@Test
	void logsPartitionManagerAndWorkerSteps(@Qualifier("partitionedJob") @Autowired Job job, CapturedOutput output)
			throws Exception {
		JobExecution execution = run(job);
		assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

		// 2 workers, the manager, the job
		List<String> lines = endLines(output, 4);
		assertThat(startLines(output)).filteredOn((line) -> line.startsWith("Batch step started:"))
			.hasSize(3)
			.allMatch((line) -> line.matches(".* jobExecutionId=" + execution.getId() + " stepExecutionId=\\d+"
					+ " stepCorrelationId=" + ID));
		assertThat(lines.stream().map(BatchObservationLoggingIntegrationTests::message))
			.filteredOn((line) -> line.startsWith("Batch step ended: job=partitionedJob step=partitionWorker:"))
			.hasSize(2)
			.allMatch((line) -> line.matches(".* readCount=3 .* writeCount=3 .* readTime=" + DURATION
					+ " readCalls=4 processTime=" + DURATION + " processCalls=3 writeTime=" + DURATION
					+ " writeCalls=2"));
		assertThat(lines.stream().map(BatchObservationLoggingIntegrationTests::message))
			.filteredOn((line) -> line.startsWith("Batch step ended: job=partitionedJob step=partitionManager "))
			.singleElement()
			.satisfies((line) -> assertThat(line).contains(" readCount=6 ")
				.endsWith(" itemTimings=n/a reason=\"PartitionStep emits no item-level observations\""));
	}

	@Test
	void attributesItemsToTheRightStepWhenStepsRunConcurrently(@Qualifier("splitJob") @Autowired Job job,
			CapturedOutput output) throws Exception {
		JobExecution execution = run(job);
		assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

		List<String> lines = endLines(output, 3);
		// the split steps start on other threads, and still get their job execution id
		assertThat(startLines(output)).filteredOn((line) -> line.startsWith("Batch step started:"))
			.hasSize(2)
			.allMatch((line) -> line.matches(".* jobExecutionId=" + execution.getId() + " stepExecutionId=\\d+"
					+ " stepCorrelationId=" + ID));
		assertThat(lines.stream().map(BatchObservationLoggingIntegrationTests::message))
			.anyMatch((line) -> line.matches("Batch step ended: job=splitJob step=splitStepA .* readCount=4 .*"
					+ " readCalls=5 .* processCalls=4 .* writeCalls=1"))
			.anyMatch((line) -> line.matches("Batch step ended: job=splitJob step=splitStepB .* readCount=2 .*"
					+ " readCalls=3 .* processCalls=2 .* writeCalls=1"));
		assertThat(message(lines.get(2))).matches("Batch job ended: job=splitJob .* status=COMPLETED .* steps=2");
	}

	@Test
	void logsAChildJobWithItsOwnExecution(@Qualifier("parentJob") @Autowired Job job, CapturedOutput output)
			throws Exception {
		JobExecution execution = run(job);
		assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

		// parentJob started, childJobStep started, childJob started, childStep started,
		// childStep ended, childJob ended, childJobStep ended, parentJob ended
		List<String> all = handlerLines(output);
		assertThat(all).hasSize(8).allSatisfy((line) -> assertThat(line).contains(" INFO "));
		assertThat(all.stream().map(BatchObservationLoggingIntegrationTests::message).map((line) -> line.split(":")[0]))
			.containsExactly("Batch job started", "Batch step started", "Batch job started", "Batch step started",
					"Batch step ended", "Batch job ended", "Batch step ended", "Batch job ended");
		List<String> lines = endLines(output, 4);
		assertThat(message(lines.get(1))).matches("Batch job ended: job=childJob jobInstanceId=\\d+ jobExecutionId=\\d+"
				+ " status=COMPLETED exitCode=COMPLETED duration=" + DURATION + " steps=1");
		assertThat(message(lines.get(3))).matches("Batch job ended: job=parentJob jobInstanceId=\\d+ jobExecutionId=\\d+"
				+ " status=COMPLETED exitCode=COMPLETED duration=" + DURATION + " steps=1");
	}

	@Test
	void countsSkippedItems(@Qualifier("skippingJob") @Autowired Job job, CapturedOutput output) throws Exception {
		JobExecution execution = run(job);
		assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

		List<String> lines = endLines(output, 2);
		assertThat(lines.get(0)).contains(" INFO ");
		assertThat(message(lines.get(0))).matches("Batch step ended: job=skippingJob step=skippingStep"
				+ " jobExecutionId=\\d+ stepExecutionId=\\d+ status=COMPLETED exitCode=COMPLETED duration=" + DURATION
				+ " readCount=4 filterCount=0 writeCount=3 readSkipCount=0 processSkipCount=1 writeSkipCount=0"
				+ " commitCount=1 rollbackCount=0 readTime=" + DURATION + " readCalls=5 processTime=" + DURATION
				+ " processCalls=4 processErrors=1 writeTime=" + DURATION + " writeCalls=1");
	}

	@Test
	void logsAStoppedJobAtWarnRatherThanAsAFailure(@Qualifier("stoppableJob") @Autowired Job job,
			@Autowired TestJobs.StoppableJobConfiguration.Running running, CapturedOutput output) throws Exception {
		CompletableFuture<JobExecution> execution = CompletableFuture.supplyAsync(() -> {
			try {
				return run(job);
			}
			catch (Exception ex) {
				throw new IllegalStateException(ex);
			}
		});
		assertThat(running.started.await(10, TimeUnit.SECONDS)).isTrue();
		this.jobOperator.stop(running.jobExecution.get());
		assertThat(execution.get(30, TimeUnit.SECONDS).getStatus()).isEqualTo(BatchStatus.STOPPED);

		List<String> lines = endLines(output, 2);
		assertThat(lines.get(0)).contains(" WARN ");
		assertThat(message(lines.get(0))).matches("Batch step ended: job=stoppableJob step=slowStep jobExecutionId=\\d+"
				+ " stepExecutionId=\\d+ status=STOPPED exitCode=STOPPED duration=" + DURATION + " readCount=\\d+ .*")
			.doesNotContain("failure=");
		assertThat(lines.get(1)).contains(" WARN ");
		assertThat(message(lines.get(1))).matches("Batch job ended: job=stoppableJob jobInstanceId=\\d+ jobExecutionId=\\d+"
				+ " status=STOPPED exitCode=STOPPED duration=" + DURATION + " steps=1 stoppedStep=slowStep");
	}

	@Test
	void logsAFlowStepAndItsInnerStep(@Qualifier("flowStepJob") @Autowired Job job, CapturedOutput output)
			throws Exception {
		JobExecution execution = run(job);
		assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

		// innerStep, outerFlowStep, the job
		List<String> lines = endLines(output, 3);
		assertThat(message(lines.get(0))).matches("Batch step ended: job=flowStepJob step=innerStep .* readCount=2 .*"
				+ " readTime=" + DURATION + " readCalls=3 processTime=" + DURATION + " processCalls=2 writeTime="
				+ DURATION + " writeCalls=1");
		assertThat(message(lines.get(1))).startsWith("Batch step ended: job=flowStepJob step=outerFlowStep ")
			.endsWith(" itemTimings=n/a reason=\"FlowStep emits no item-level observations\"");
	}

	@Test
	void logsNothingForStepsThatSpringBatchDoesNotObserve(@Qualifier("unobservedStepsJob") @Autowired Job job,
			CapturedOutput output) throws Exception {
		JobExecution execution = run(job);
		assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

		// customStep does not extend AbstractStep: never observed. noopRegistryStep has an
		// explicit NOOP registry: kept by Spring Batch 6.1, replaced by Spring Batch 6.0
		boolean springBatch61 = ClassUtils.hasMethod(AbstractStep.class, "getObservationRegistry");
		List<String> lines = endLines(output, springBatch61 ? 1 : 2);
		assertThat(lines).noneMatch((line) -> line.contains("step=customStep"));
		assertThat(message(lines.get(lines.size() - 1))).matches("Batch job ended: job=unobservedStepsJob .*"
				+ " status=COMPLETED .* steps=2");
	}

	@Test
	void logsNothingForALaunchThatSpringBatchRejectsBeforeRunningTheJob(@Qualifier("reportJob") @Autowired Job job,
			CapturedOutput output) throws Exception {
		JobParameters parameters = new JobParametersBuilder().addLong("run", RUN.incrementAndGet())
			.toJobParameters();
		this.jobOperator.start(job, parameters);
		int linesOfTheFirstRun = handlerLines(output).size();
		assertThatExceptionOfType(JobInstanceAlreadyCompleteException.class)
			.isThrownBy(() -> this.jobOperator.start(job, parameters));
		assertThat(handlerLines(output)).hasSize(linesOfTheFirstRun);
	}

	@Test
	void putsTheCorrelationIdsOnSpringBatchApplicationAndStarterLines(@Qualifier("correlatedJob") @Autowired Job job,
			CapturedOutput output) throws Exception {
		JobExecution execution = run(job);
		assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

		String jobId = correlationId(output, "Batch job started: job=correlatedJob ", "jobCorrelationId");
		String stepId = correlationId(output, "Batch step started: job=correlatedJob step=correlatedStep ",
				"stepCorrelationId");
		String concurrentStepId = correlationId(output,
				"Batch step started: job=correlatedJob step=correlatedConcurrentStep ", "stepCorrelationId");
		assertThat(stepId).isNotEqualTo(concurrentStepId);

		// Spring Batch's launch and completion lines, the starter's job lines: the job id only
		assertThat(lines(output, "TaskExecutorJobLauncher", "name=correlatedJob")).hasSize(2)
			.allSatisfy((line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + ",]"));
		assertThat(lines(output, "Batch job ", "job=correlatedJob ")).hasSize(2)
			.allSatisfy((line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + ",]"));

		// Spring Batch's step lines, the starter's step lines, the application's lines: both
		assertThat(lines(output, "Executing step: [correlatedStep]")).singleElement()
			.satisfies((line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + "," + stepId + "]"));
		assertThat(lines(output, "Step: [correlatedStep] executed in")).singleElement()
			.satisfies((line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + "," + stepId + "]"));
		assertThat(lines(output, "Batch step ", "step=correlatedStep ")).hasSize(2)
			.allSatisfy((line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + "," + stepId + "]"));
		assertThat(lines(output, "TestApplicationCode")).filteredOn((line) -> line.matches(".*Processing [abc]$"))
			.hasSize(3)
			.allSatisfy((line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + "," + stepId + "]"));

		assertThat(lines(output, "TestApplicationCode")).filteredOn((line) -> line.matches(".*Reading [abc]$"))
			.hasSize(3)
			.allSatisfy((line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + "," + stepId + "]"));
		assertThat(lines(output, "TestApplicationCode")).filteredOn((line) -> line.matches(".*(Before|After) step$"))
			.hasSize(2)
			.allSatisfy((line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + "," + stepId + "]"));
		// Spring Batch closes the item streams after the step observation: the job id only
		assertThat(lines(output, "TestApplicationCode", "Closing writer")).singleElement()
			.satisfies((line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + ",]"));

		// items processed on other threads carry the ids of their step
		assertThat(lines(output, "TestApplicationCode")).filteredOn((line) -> line.matches(".*Processing [defg]$"))
			.hasSize(4)
			.allSatisfy((line) -> assertThat(line).contains("correlated-"))
			.allSatisfy(
					(line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + "," + concurrentStepId + "]"));

		// nothing is left in the MDC of the launching thread
		assertThat(MDC.get(CorrelationIds.JOB_KEY)).isNull();
		assertThat(MDC.get(CorrelationIds.STEP_KEY)).isNull();
	}

	@Test
	void givesTheChildJobOfAJobStepItsOwnCorrelationId(@Qualifier("parentJob") @Autowired Job job,
			CapturedOutput output) throws Exception {
		assertThat(run(job).getStatus()).isEqualTo(BatchStatus.COMPLETED);

		String parentJobId = correlationId(output, "Batch job started: job=parentJob ", "jobCorrelationId");
		String childJobId = correlationId(output, "Batch job started: job=childJob ", "jobCorrelationId");
		String jobStepId = correlationId(output, "Batch step started: job=parentJob step=childJobStep ",
				"stepCorrelationId");
		String childStepId = correlationId(output, "Batch step started: job=childJob step=childStep ",
				"stepCorrelationId");
		assertThat(childJobId).isNotEqualTo(parentJobId);

		assertThat(lines(output, "Batch job ", "job=childJob ")).hasSize(2)
			.allSatisfy((line) -> assertThat(correlation(line)).isEqualTo("[" + childJobId + ",]"));
		assertThat(lines(output, "Batch step ", "step=childStep ")).hasSize(2)
			.allSatisfy((line) -> assertThat(correlation(line)).isEqualTo("[" + childJobId + "," + childStepId + "]"));
		// once the child job is done, the parent's ids are back
		assertThat(lines(output, "Batch step ", "step=childJobStep ")).hasSize(2)
			.allSatisfy((line) -> assertThat(correlation(line)).isEqualTo("[" + parentJobId + "," + jobStepId + "]"));
		assertThat(lines(output, "Batch job ", "job=parentJob ")).hasSize(2)
			.allSatisfy((line) -> assertThat(correlation(line)).isEqualTo("[" + parentJobId + ",]"));
	}

	@Test
	void givesEachStepRunningConcurrentlyOrNestedItsOwnCorrelationId(@Qualifier("splitJob") @Autowired Job splitJob,
			@Qualifier("partitionedJob") @Autowired Job partitionedJob, CapturedOutput output) throws Exception {
		assertThat(run(splitJob).getStatus()).isEqualTo(BatchStatus.COMPLETED);
		assertThat(run(partitionedJob).getStatus()).isEqualTo(BatchStatus.COMPLETED);

		// the split steps run on other threads
		String splitJobId = correlationId(output, "Batch job started: job=splitJob ", "jobCorrelationId");
		for (String step : List.of("splitStepA", "splitStepB")) {
			String stepId = correlationId(output, "Batch step started: job=splitJob step=" + step + " ",
					"stepCorrelationId");
			assertThat(lines(output, "Batch step ", "step=" + step + " ")).hasSize(2)
				.allSatisfy((line) -> assertThat(line).contains("split-"))
				.allSatisfy((line) -> assertThat(correlation(line)).isEqualTo("[" + splitJobId + "," + stepId + "]"));
		}

		// the partition workers run inside the manager step, on the same thread
		String partitionedJobId = correlationId(output, "Batch job started: job=partitionedJob ", "jobCorrelationId");
		for (String step : List.of("partitionWorker:partition0", "partitionWorker:partition1", "partitionManager")) {
			String stepId = correlationId(output, "Batch step started: job=partitionedJob step=" + step + " ",
					"stepCorrelationId");
			assertThat(lines(output, "Batch step ", "step=" + step + " ")).hasSize(2)
				.allSatisfy(
						(line) -> assertThat(correlation(line)).isEqualTo("[" + partitionedJobId + "," + stepId + "]"));
		}
	}

	@Test
	void logsTheJobEndWhenAStepFailsBeforeItsWorkStarts(@Qualifier("beforeStepFailureJob") @Autowired Job beforeStepFailureJob,
			@Qualifier("openFailureJob") @Autowired Job openFailureJob, CapturedOutput output) throws Exception {
		assertThat(run(beforeStepFailureJob).getStatus()).isEqualTo(BatchStatus.FAILED);
		assertThat(run(openFailureJob).getStatus()).isEqualTo(BatchStatus.FAILED);

		assertThat(lines(output, "Batch job ended: job=beforeStepFailureJob ")).singleElement()
			.satisfies((line) -> assertThat(line).contains(" ERROR "))
			.satisfies((line) -> assertThat(message(line)).matches("Batch job ended: job=beforeStepFailureJob .*"
					+ " status=FAILED .* failedStep=beforeStepFailingStep"
					+ " failure=\"java\\.lang\\.IllegalStateException: Boom in beforeStep\""));
		assertThat(lines(output, "Batch job ended: job=openFailureJob ")).singleElement()
			.satisfies((line) -> assertThat(line).contains(" ERROR "))
			.satisfies((line) -> assertThat(message(line)).matches("Batch job ended: job=openFailureJob .*"
					+ " status=FAILED .* failedStep=openFailingStep failure=\".*Input file not found\""));
		assertThat(output.getOut()).doesNotContain("Unable to log Spring Batch observation");
	}

	@Test
	void givesAJobChainedFromAnotherJobsAfterJobItsOwnCorrelationId(@Qualifier("outerJob") @Autowired Job job,
			CapturedOutput output) throws Exception {
		assertThat(run(job).getStatus()).isEqualTo(BatchStatus.COMPLETED);

		String outerJobId = correlationId(output, "Batch job started: job=outerJob ", "jobCorrelationId");
		String chainedJobId = correlationId(output, "Batch job started: job=chainedJob ", "jobCorrelationId");
		assertThat(chainedJobId).isNotEqualTo(outerJobId);
		assertThat(lines(output, "Batch job ", "job=chainedJob ")).hasSize(2)
			.allSatisfy((line) -> assertThat(correlation(line)).startsWith("[" + chainedJobId + ","));
		assertThat(lines(output, "Batch step ", "step=chainedStep ")).hasSize(2)
			.allSatisfy((line) -> assertThat(correlation(line)).startsWith("[" + chainedJobId + ","));
		assertThat(lines(output, "Batch job ", "job=outerJob ")).hasSize(2)
			.allSatisfy((line) -> assertThat(correlation(line)).isEqualTo("[" + outerJobId + ",]"));
		// a known limitation: an observation in the chained job's afterJob listener is named
		// after the first job. startNextInstance opens no launch observation of its own, so
		// the first job's launch is the current observation there
		assertThat(lines(output, "Batch observation ended: ", "observation=test.chained.afterJob ")).singleElement()
			.satisfies((line) -> assertThat(message(line)).matches("Batch observation ended: job=outerJob"
					+ " observation=test\\.chained\\.afterJob parent=spring\\.batch\\.job\\.launch\\.count duration="
					+ DURATION));
	}

	/**
	 * What the starter does with Micrometer's Observation API used by an application, as
	 * documented in the README ("Using Micrometer's Observation API").
	 */
	@Test
	void logsTheObservationsOfTheApplicationThatRunInAJob(@Qualifier("observationApiJob") @Autowired Job job,
			@Autowired ObservationRegistry registry, CapturedOutput output) throws Exception {
		assertThat(run(job).getStatus()).isEqualTo(BatchStatus.COMPLETED);
		// an observation outside of any job: not logged
		Observation.createNotStarted("test.outside", registry).observe(() -> {
		});

		String jobId = correlationId(output, "Batch job started: job=observationApiJob ", "jobCorrelationId");
		String taskletId = correlationId(output, "Batch step started: job=observationApiJob step=observationApiTasklet ",
				"stepCorrelationId");
		String chunkId = correlationId(output, "Batch step started: job=observationApiJob step=observationApiChunk ",
				"stepCorrelationId");
		String concurrentId = correlationId(output,
				"Batch step started: job=observationApiJob step=observationApiConcurrentChunk ", "stepCorrelationId");

		// one line per observation of the application, when it ends
		assertThat(lines(output, "Batch observation ended: ")).hasSize(1 + 1 + 1 + 1 + 1 + 4 + 3 + 3 + 1 + 4 + 1)
			.noneMatch((line) -> line.contains("test.outside"));
		// named by a convention when it starts, e.g. by Spring's RestClient: logged as well
		assertThat(lines(output, "Batch observation ended: ", "observation=test.convention ")).singleElement()
			.satisfies((line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + "," + taskletId + "]"))
			.satisfies((line) -> assertThat(message(line)).matches("Batch observation ended: job=observationApiJob"
					+ " step=observationApiTasklet observation=test\\.convention parent=spring\\.batch\\.step duration="
					+ DURATION + " kind=convention"));
		// stopped on another thread: the line carries the ids of the thread it started on
		assertThat(lines(output, "Batch observation ended: ", "observation=test.handoff ")).singleElement()
			.satisfies((line) -> assertThat(line).doesNotContain("[           main]"))
			.satisfies((line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + "," + taskletId + "]"))
			.satisfies((line) -> assertThat(message(line)).matches("Batch observation ended: job=observationApiJob"
					+ " step=observationApiTasklet observation=test\\.handoff parent=spring\\.batch\\.step duration="
					+ DURATION));
		// in a job listener: the job, no step
		assertThat(lines(output, "Batch observation ended: ", "observation=test.prepare ")).singleElement()
			.satisfies((line) -> assertThat(line).contains(" INFO "))
			.satisfies((line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + ",]"))
			.satisfies((line) -> assertThat(message(line)).matches("Batch observation ended: job=observationApiJob"
					+ " observation=test\\.prepare parent=spring\\.batch\\.job duration=" + DURATION));
		// a failed observation: ERROR, with its failure
		assertThat(lines(output, "Batch observation ended: ", "observation=test.notify ")).singleElement()
			.satisfies((line) -> assertThat(line).contains(" ERROR "))
			.satisfies((line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + "," + taskletId + "]"))
			.satisfies((line) -> assertThat(message(line)).matches("Batch observation ended: job=observationApiJob"
					+ " step=observationApiTasklet observation=test\\.notify parent=spring\\.batch\\.step duration="
					+ DURATION + " failure=\"java\\.lang\\.IllegalStateException: Mail server down\""));
		// in a processor: the item's observation is the parent; low then high cardinality key-values
		assertThat(lines(output, "Batch observation ended: ", "observation=test.render ")).hasSize(3)
			.allSatisfy((line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + "," + chunkId + "]"))
			.allSatisfy((line) -> assertThat(message(line)).matches("Batch observation ended: job=observationApiJob"
					+ " step=observationApiChunk observation=test\\.render parent=spring\\.batch\\.item\\.process"
					+ " duration=" + DURATION + " format=pdf item=[abc]"));
		// in a beforeStep listener: the step's observation is the parent
		assertThat(lines(output, "Batch observation ended: ", "observation=test.open ")).singleElement()
			.satisfies((line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + "," + chunkId + "]"))
			.satisfies((line) -> assertThat(message(line)).matches("Batch observation ended: job=observationApiJob"
					+ " step=observationApiChunk observation=test\\.open parent=spring\\.batch\\.step duration=" + DURATION));
		// in a reader: the read's observation is the parent; 3 items, then the end of the input
		assertThat(lines(output, "Batch observation ended: ", "observation=test.read ")).hasSize(4)
			.allSatisfy((line) -> assertThat(message(line)).matches("Batch observation ended: job=observationApiJob"
					+ " step=observationApiChunk observation=test\\.read parent=spring\\.batch\\.item\\.read duration="
					+ DURATION));
		// a nested observation: its parent is the enclosing observation of the application
		assertThat(lines(output, "Batch observation ended: ", "observation=test.font ")).hasSize(3)
			.allSatisfy((line) -> assertThat(message(line)).matches("Batch observation ended: job=observationApiJob"
					+ " step=observationApiChunk observation=test\\.font parent=test\\.render duration=" + DURATION));
		// in an afterStep listener: the job's observation is the parent, but the step is known
		assertThat(lines(output, "Batch observation ended: ", "observation=test.verify ")).singleElement()
			.satisfies((line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + "," + chunkId + "]"))
			.satisfies((line) -> assertThat(message(line)).matches("Batch observation ended: job=observationApiJob"
					+ " step=observationApiChunk observation=test\\.verify parent=spring\\.batch\\.job duration=" + DURATION));
		// in an afterJob listener, after the job's observation has stopped: still the job
		assertThat(lines(output, "Batch observation ended: ", "observation=test.report ")).singleElement()
			.satisfies((line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + ",]"))
			.satisfies((line) -> assertThat(message(line)).matches("Batch observation ended: job=observationApiJob"
					+ " observation=test\\.report parent=spring\\.batch\\.job\\.launch\\.count duration=" + DURATION));
		// on other threads: still the right job and step
		assertThat(lines(output, "Batch observation ended: ", "observation=test.render.async ")).hasSize(4)
			// the console pattern keeps the last 15 characters of the thread name
			.allSatisfy((line) -> assertThat(line).contains("[servation-api-"))
			.allSatisfy((line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + "," + concurrentId + "]"))
			.allSatisfy((line) -> assertThat(message(line)).matches("Batch observation ended: job=observationApiJob"
					+ " step=observationApiConcurrentChunk observation=test\\.render\\.async"
					+ " parent=spring\\.batch\\.item\\.process duration=" + DURATION));

		// the job and step lines are not changed: one start and one end line per step and job
		List<String> lines = endLines(output, 4);
		// a key-value added to Spring Batch's step observation is not printed
		assertThat(lines).noneMatch((line) -> line.contains("recipients"));
		// the time of the application's observations is part of the item time they run in:
		// 3 x 20 ms in processTime
		String chunkStepLine = message(lines.get(1));
		Matcher processTime = Pattern.compile(" processTime=(\\d+\\.\\d{3})ms ").matcher(chunkStepLine);
		assertThat(processTime.find()).as(chunkStepLine).isTrue();
		assertThat(Double.parseDouble(processTime.group(1))).isGreaterThanOrEqualTo(60.0);
		// the lines logged inside the application's observations carry the correlation ids
		assertThat(lines(output, "TestApplicationCode", "Rendering ")).hasSize(7)
			.filteredOn((line) -> !line.contains(" on observation-api-"))
			.hasSize(3)
			.allSatisfy((line) -> assertThat(correlation(line)).isEqualTo("[" + jobId + "," + chunkId + "]"));

		// the current observation in each kind of code
		assertThat(TestJobs.ObservationApiJobConfiguration.CURRENT).containsEntry("beforeJob", "spring.batch.job")
			.containsEntry("tasklet", "spring.batch.step")
			.containsEntry("beforeStep", "spring.batch.step")
			.containsEntry("reader", "spring.batch.item.read")
			.containsEntry("processor", "spring.batch.item.process")
			.containsEntry("writer", "spring.batch.chunk.write")
			.containsEntry("afterStep", "spring.batch.job")
			.containsEntry("afterJob", "spring.batch.job.launch.count");
	}

	/**
	 * A job and a step that are not beans emit no observation, so they get no line; an
	 * observation of the application that runs in them is still logged, with their names.
	 */
	@Test
	void logsTheObservationsOfTheApplicationInJobsAndStepsThatAreNotBeans(@Autowired JobRepository jobRepository,
			@Autowired ObservationRegistry registry, CapturedOutput output) throws Exception {
		Step step = new StepBuilder("codeStep", jobRepository).tasklet((contribution, chunkContext) -> {
			Observation.createNotStarted("test.inline", registry).observe(() -> {
			});
			return RepeatStatus.FINISHED;
		}, new ResourcelessTransactionManager()).build();
		Job job = new JobBuilder("codeJob", jobRepository).start(step).build();
		assertThat(run(job).getStatus()).isEqualTo(BatchStatus.COMPLETED);

		assertThat(loggedLines(output, "codeJob")).isEmpty();
		assertThat(lines(output, "Batch observation ended: ")).singleElement()
			// no parent: no observation is current in a step that isn't observed; the job and
			// step come from Spring Batch's step scope
			.satisfies((line) -> assertThat(message(line)).matches("Batch observation ended: job=codeJob step=codeStep"
					+ " observation=test\\.inline duration=" + DURATION));
	}

	/**
	 * Observations of the application in steps run inside other steps, and in the afterJob
	 * listener of a job run by a job step, are attributed to that step or job, not to the
	 * one containing it.
	 */
	@Test
	void attributesTheObservationsOfNestedStepsAndJobsToThem(@Qualifier("nestedObservationJob") @Autowired Job job,
			CapturedOutput output) throws Exception {
		assertThat(run(job).getStatus()).isEqualTo(BatchStatus.COMPLETED);

		assertThat(lines(output, "Batch observation ended: ")).hasSize(6);
		// a partition worker on the manager's thread, and the step of a FlowStep: their
		// afterStep listeners and item streams' close() run once their own observation's
		// scope is closed, so the parent is the observation of the step containing them
		for (String observation : List.of("test.worker.afterStep", "test.worker.close")) {
			assertThat(lines(output, "Batch observation ended: ", "observation=" + observation + " ")).singleElement()
				.satisfies((line) -> assertThat(message(line))
					.matches("Batch observation ended: job=nestedObservationJob step=nestedWorker:p0 observation="
							+ Pattern.quote(observation) + " parent=spring\\.batch\\.step duration=" + DURATION));
		}
		for (String observation : List.of("test.inner.afterStep", "test.inner.close")) {
			assertThat(lines(output, "Batch observation ended: ", "observation=" + observation + " ")).singleElement()
				.satisfies((line) -> assertThat(message(line))
					.matches("Batch observation ended: job=nestedObservationJob step=nestedInner observation="
							+ Pattern.quote(observation) + " parent=spring\\.batch\\.step duration=" + DURATION));
		}
		// the afterJob listener of a job launched with JobOperator.start from another job's
		// afterJob listener: that job, not the other one
		assertThat(lines(output, "Batch observation ended: ", "observation=test.started.afterJob ")).singleElement()
			.satisfies((line) -> assertThat(message(line)).matches("Batch observation ended: job=nestedStartedJob"
					+ " observation=test\\.started\\.afterJob parent=spring\\.batch\\.job\\.launch\\.count duration="
					+ DURATION));
		// the afterJob listener of the job run by the job step: that job, not the job step's
		assertThat(lines(output, "Batch observation ended: ", "observation=test.child.afterJob ")).singleElement()
			.satisfies((line) -> assertThat(message(line)).matches("Batch observation ended: job=nestedChildJob"
					+ " observation=test\\.child\\.afterJob parent=spring\\.batch\\.job\\.launch\\.count duration="
					+ DURATION));
	}

	private JobExecution run(Job job) throws Exception {
		return this.jobOperator.start(job,
				new JobParametersBuilder().addLong("run", RUN.incrementAndGet()).toJobParameters());
	}

	private static StepExecution stepExecution(JobExecution execution, String stepName) {
		return execution.getStepExecutions()
			.stream()
			.filter((stepExecution) -> stepExecution.getStepName().equals(stepName))
			.findFirst()
			.orElseThrow();
	}

	/**
	 * Asserts that the starter logged the given number of end lines, one start line at
	 * INFO for each of them, and nothing else, and returns the end lines.
	 */
	private static List<String> endLines(CapturedOutput output, int count) {
		List<String> all = handlerLines(output).stream()
			.filter((line) -> !line.contains("Batch observation ended: "))
			.toList();
		List<String> ends = all.stream().filter((line) -> line.matches(".*Batch (job|step) ended: .*")).toList();
		assertThat(ends).hasSize(count);
		assertThat(startLines(output)).hasSize(count);
		assertThat(all.stream().filter((line) -> line.matches(".*Batch (job|step) started: .*")))
			.allSatisfy((line) -> assertThat(line).contains(" INFO "));
		assertThat(all).hasSize(2 * count);
		return ends;
	}

	/** The messages of the start lines logged by the starter. */
	private static List<String> startLines(CapturedOutput output) {
		return handlerLines(output).stream()
			.filter((line) -> line.matches(".*Batch (job|step) started: .*"))
			.map(BatchObservationLoggingIntegrationTests::message)
			.toList();
	}

	/** All the lines logged by the starter's logger. */
	static List<String> handlerLines(CapturedOutput output) {
		return Arrays.stream(output.getOut().split("\\R"))
			.filter((line) -> line.contains("BatchObservationLoggingHandler"))
			.toList();
	}

	/** The start and end lines logged by the starter for the given job, in order. */
	static List<String> loggedLines(CapturedOutput output, String jobName) {
		return Arrays.stream(output.getOut().split("\\R"))
			.filter((line) -> line.matches(".*Batch (job|step) (started|ended): job=" + jobName + " .*"))
			.toList();
	}

	/** The lines of the output that contain all the given texts. */
	static List<String> lines(CapturedOutput output, String... texts) {
		return Arrays.stream(output.getOut().split("\\R"))
			.filter((line) -> Arrays.stream(texts).allMatch(line::contains))
			.toList();
	}

	/**
	 * The correlation ids printed by the log pattern of the test, e.g.
	 * {@code [1a2b3c4d5e6f7a8b,]} or {@code [,]} when there are none.
	 */
	static String correlation(String line) {
		Matcher matcher = Pattern.compile("\\[(" + ID + ")?,(" + ID + ")?\\]").matcher(line);
		return matcher.find() ? matcher.group() : "none";
	}

	/** The value of a correlation id key in the first line that contains the given text. */
	static String correlationId(CapturedOutput output, String text, String key) {
		String line = lines(output, text).get(0);
		Matcher matcher = Pattern.compile(" " + key + "=(" + ID + ")").matcher(line);
		assertThat(matcher.find()).as(line).isTrue();
		return matcher.group(1);
	}

	/** The message of a log line, without the timestamp, level, thread and logger. */
	static String message(String line) {
		return line.substring(line.indexOf("Batch "));
	}

}
