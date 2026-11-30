package com.example.batch.sample;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.Bean;
import org.springframework.test.annotation.DirtiesContext;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs the sample job in the real application, which only adds the starter as a
 * dependency, and asserts the log lines.
 */
@SpringBootTest(properties = "spring.batch.job.enabled=false")
@ExtendWith(OutputCaptureExtension.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD) // fresh PersonStore per test
class SampleBatchApplicationTests {

	/** A duration as formatted by the starter: 0.042ms, 12.500ms, 3.250s, 2m5.000s... */
	private static final String DURATION = "(?:\\d+\\.\\d{3}ms|(?:\\d+h)?(?:\\d+m)?\\d+\\.\\d{3}s)";

	/** A correlation id: 16 hexadecimal characters. */
	private static final String ID = "[0-9a-f]{16}";

	@Autowired
	private JobOperator jobOperator;

	@Autowired
	private Job personImportJob;

	@Test
	void logsASuccessfulStepAndAFailingStep(CapturedOutput output) throws Exception {
		JobExecution execution = this.jobOperator.start(this.personImportJob,
				new JobParametersBuilder().addString("simulateFailure", "true").toJobParameters());
		assertThat(execution.getStatus()).isEqualTo(BatchStatus.FAILED);
		long jobInstanceId = execution.getJobInstance().getId();
		long jobExecutionId = execution.getId();
		long importId = stepExecution(execution, "importPersons").getId();
		long exportId = stepExecution(execution, "exportPersons").getId();

		List<String> lines = loggedLines(output);
		// a start line (INFO) and an end line per job and per step: nothing per item
		assertThat(lines).hasSize(6);

		assertThat(lines.get(0)).contains(" INFO ");
		assertThat(message(lines.get(0))).matches("Batch job started: job=personImportJob jobInstanceId="
				+ jobInstanceId + " jobExecutionId=" + jobExecutionId + " jobCorrelationId=" + ID);

		// importPersons: succeeds (INFO), and its chunk-oriented step emits item-level
		// observations, hence the timings
		assertThat(lines.get(1)).contains(" INFO ");
		assertThat(message(lines.get(1))).matches("Batch step started: job=personImportJob step=importPersons"
				+ " jobExecutionId=" + jobExecutionId + " stepExecutionId=" + importId + " stepCorrelationId=" + ID);
		assertThat(lines.get(2)).contains(" INFO ");
		assertThat(message(lines.get(2))).matches("Batch step ended: job=personImportJob step=importPersons jobExecutionId="
				+ jobExecutionId + " stepExecutionId=" + importId + " status=COMPLETED exitCode=COMPLETED duration="
				+ DURATION
				+ " readCount=12 filterCount=3 writeCount=9 readSkipCount=0 processSkipCount=0 writeSkipCount=0"
				+ " commitCount=3 rollbackCount=0 readTime=" + DURATION + " readCalls=13 processTime=" + DURATION
				+ " processCalls=12 writeTime=" + DURATION + " writeCalls=3");

		// exportPersons: fails on its second chunk (ERROR); legacy API, so counts but no
		// timings
		assertThat(lines.get(3)).contains(" INFO ");
		assertThat(message(lines.get(3))).matches("Batch step started: job=personImportJob step=exportPersons"
				+ " jobExecutionId=" + jobExecutionId + " stepExecutionId=" + exportId + " stepCorrelationId=" + ID);
		assertThat(lines.get(4)).contains(" ERROR ");
		assertThat(message(lines.get(4))).matches("Batch step ended: job=personImportJob step=exportPersons jobExecutionId="
				+ jobExecutionId + " stepExecutionId=" + exportId + " status=FAILED exitCode=FAILED duration=" + DURATION
				+ " readCount=6 filterCount=0 writeCount=3 readSkipCount=0 processSkipCount=0 writeSkipCount=0"
				+ " commitCount=1 rollbackCount=1 itemTimings=n/a reason=\"chunk step built with the deprecated"
				+ " chunk\\(size, transactionManager\\) API, which emits no item-level observations\""
				+ " failure=\"java\\.lang\\.IllegalStateException: Export target unavailable\"");

		assertThat(lines.get(5)).contains(" ERROR ");
		assertThat(message(lines.get(5))).matches("Batch job ended: job=personImportJob jobInstanceId="
				+ jobInstanceId + " jobExecutionId=" + jobExecutionId
				+ " status=FAILED exitCode=FAILED duration=" + DURATION + " steps=2 failedStep=exportPersons"
				+ " failure=\"java\\.lang\\.IllegalStateException: Export target unavailable\"");
	}

	@Test
	void logsASuccessfulJob(CapturedOutput output) throws Exception {
		JobExecution execution = this.jobOperator.start(this.personImportJob,
				new JobParametersBuilder().addString("simulateFailure", "false").toJobParameters());
		assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

		List<String> lines = loggedLines(output);
		assertThat(lines).hasSize(6).allSatisfy((line) -> assertThat(line).contains(" INFO ").doesNotContain("failure="));
		assertThat(lines.stream().map(SampleBatchApplicationTests::message).map((line) -> line.split(":")[0]))
			.containsExactly("Batch job started", "Batch step started", "Batch step ended", "Batch step started",
					"Batch step ended", "Batch job ended");
		assertThat(message(lines.get(4))).contains(" readCount=9 filterCount=0 writeCount=9 ");
		assertThat(message(lines.get(5))).matches("Batch job ended: job=personImportJob jobInstanceId=\\d+"
				+ " jobExecutionId=\\d+ status=COMPLETED exitCode=COMPLETED duration=" + DURATION + " steps=2");
	}

	@Test
	void putsTheCorrelationIdsOnSpringBatchApplicationAndStarterLines(CapturedOutput output) throws Exception {
		JobExecution execution = this.jobOperator.start(this.personImportJob,
				new JobParametersBuilder().addString("simulateFailure", "false").toJobParameters());
		assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

		String jobId = correlationId(output, "Batch job started: job=personImportJob ", "jobCorrelationId");
		String importId = correlationId(output, "Batch step started: job=personImportJob step=importPersons ",
				"stepCorrelationId");
		String exportId = correlationId(output, "Batch step started: job=personImportJob step=exportPersons ",
				"stepCorrelationId");

		// Spring Batch's launch and completion lines: the job id
		assertThat(lines(output, "TaskExecutorJobLauncher", "name=personImportJob")).hasSize(2)
			.allSatisfy((line) -> assertThat(line).contains("[" + jobId + ",] "));
		// Spring Batch's step lines: the job id and the step id
		assertThat(lines(output, "Executing step: [importPersons]")).singleElement()
			.satisfies((line) -> assertThat(line).contains("[" + jobId + "," + importId + "] "));
		assertThat(lines(output, "Executing step: [exportPersons]")).singleElement()
			.satisfies((line) -> assertThat(line).contains("[" + jobId + "," + exportId + "] "));
		// the application's lines: the job id and the step id
		assertThat(lines(output, "ExportWriter", "Exported 3 persons")).hasSize(3)
			.allSatisfy((line) -> assertThat(line).contains("[" + jobId + "," + exportId + "] "));
		// the starter's lines
		assertThat(lines(output, "Batch job ")).hasSize(2)
			.allSatisfy((line) -> assertThat(line).contains("[" + jobId + ",] "));
		assertThat(lines(output, "Batch step ", "step=importPersons ")).hasSize(2)
			.allSatisfy((line) -> assertThat(line).contains("[" + jobId + "," + importId + "] "));
	}

	private static List<String> lines(CapturedOutput output, String... texts) {
		return Arrays.stream(output.getOut().split("\\R"))
			.filter((line) -> Arrays.stream(texts).allMatch(line::contains))
			.toList();
	}

	private static String correlationId(CapturedOutput output, String text, String key) {
		Matcher matcher = Pattern.compile(" " + key + "=(" + ID + ")").matcher(lines(output, text).get(0));
		assertThat(matcher.find()).isTrue();
		return matcher.group(1);
	}

	/**
	 * The example of Micrometer's Observation API in the sample (PersonStoreWriter and
	 * ImportStepListener), and what the starter does with it, as documented in
	 * docs/observation-api.md.
	 */
	@Test
	void showsHowAnApplicationUsesTheObservationApi(@Autowired ObservationRecorder recorder, CapturedOutput output)
			throws Exception {
		JobExecution execution = this.jobOperator.start(this.personImportJob,
				new JobParametersBuilder().addString("simulateFailure", "false").toJobParameters());
		assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

		// PersonStoreWriter: one person.store observation per chunk, child of Spring Batch's
		// chunk write observation, with its key-values
		assertThat(recorder.stopped).filteredOn((observation) -> observation.name().equals("person.store"))
			.hasSize(3)
			.allSatisfy((observation) -> {
				assertThat(observation.parent()).isEqualTo("spring.batch.chunk.write");
				assertThat(observation.keyValues()).containsEntry("store", "in-memory").containsKey("persons");
			});
		// ImportStepListener: person.file on Spring Batch's step observation of importPersons
		assertThat(recorder.stopped)
			.filteredOn((observation) -> observation.name().equals("spring.batch.step")
					&& "importPersons".equals(observation.keyValues().get("spring.batch.step.name")))
			.singleElement()
			.satisfies((observation) -> assertThat(observation.keyValues()).containsEntry("person.file", "persons.csv"));

		String jobId = correlationId(output, "Batch job started: job=personImportJob ", "jobCorrelationId");
		String importId = correlationId(output, "Batch step started: job=personImportJob step=importPersons ",
				"stepCorrelationId");
		// today, with no tracing: the starter logs each person.store observation (the future
		// span) when it ends, with its job, step, parent, duration and key-values
		assertThat(lines(output, "Batch observation ended: ")).hasSize(3)
			.allSatisfy((line) -> assertThat(line).contains(" INFO ").contains("[" + jobId + "," + importId + "] "))
			.allSatisfy((line) -> assertThat(message(line)).matches("Batch observation ended: job=personImportJob"
					+ " step=importPersons observation=person\\.store parent=spring\\.batch\\.chunk\\.write duration="
					+ DURATION + " store=in-memory persons=[41]"));
		// the job and step lines don't change: person.file, added to Spring Batch's step
		// observation, is not printed
		assertThat(loggedLines(output)).hasSize(6)
			.noneMatch((line) -> line.contains("person.store") || line.contains("person.file"));
		// the lines logged inside person.store carry the correlation ids of the job and step
		assertThat(lines(output, "PersonStoreWriter", "Stored ")).hasSize(3)
			.allSatisfy((line) -> assertThat(line).contains("[" + jobId + "," + importId + "] "));
	}

	/** Records the observations that stop, as any other observation handler sees them. */
	static class ObservationRecorder implements ObservationHandler<Observation.Context> {

		final List<RecordedObservation> stopped = new CopyOnWriteArrayList<>();

		@Override
		public boolean supportsContext(Observation.Context context) {
			return true;
		}

		@Override
		public void onStop(Observation.Context context) {
			Map<String, String> keyValues = new HashMap<>();
			context.getAllKeyValues().forEach((keyValue) -> keyValues.put(keyValue.getKey(), keyValue.getValue()));
			String parent = (context.getParentObservation() != null)
					? context.getParentObservation().getContextView().getName() : null;
			this.stopped.add(new RecordedObservation(context.getName(), parent, keyValues));
		}

	}

	record RecordedObservation(String name, String parent, Map<String, String> keyValues) {

	}

	@TestConfiguration(proxyBeanMethods = false)
	static class ObservationRecorderConfiguration {

		@Bean
		ObservationRecorder observationRecorder() {
			return new ObservationRecorder();
		}

	}

	private static StepExecution stepExecution(JobExecution execution, String stepName) {
		return execution.getStepExecutions()
			.stream()
			.filter((stepExecution) -> stepExecution.getStepName().equals(stepName))
			.findFirst()
			.orElseThrow();
	}

	private static List<String> loggedLines(CapturedOutput output) {
		return Arrays.stream(output.getOut().split("\\R"))
			.filter((line) -> line.matches(".*Batch (job|step) (started|ended): job=personImportJob .*"))
			.toList();
	}

	private static String message(String line) {
		return line.substring(line.indexOf("Batch "));
	}

}
