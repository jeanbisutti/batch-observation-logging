package com.example.batch.observation.logging;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import io.micrometer.common.KeyValue;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationView;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.job.JobInterruptedException;
import org.springframework.batch.core.scope.context.JobContext;
import org.springframework.batch.core.scope.context.JobSynchronizationManager;
import org.springframework.batch.core.scope.context.StepContext;
import org.springframework.batch.core.scope.context.StepSynchronizationManager;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.util.PatternMatchUtils;

/**
 * {@link ObservationHandler} that logs Spring Batch executions from the observations
 * Spring Batch emits.
 * <ul>
 * <li>{@code spring.batch.job}: one line at INFO when the job execution starts (name,
 * ids), and one line when it ends (name, ids, status, exit code, duration, failure);</li>
 * <li>{@code spring.batch.step}: one line at INFO when the step execution starts (names,
 * ids), and one line when it ends, with the same information as for a job plus the item
 * counts of the {@link StepExecution} and the time spent reading, processing and writing
 * items;</li>
 * <li>{@code spring.batch.item.read}, {@code spring.batch.item.process},
 * {@code spring.batch.chunk.write}: never logged, only added to the end line of the step
 * that emitted them;</li>
 * <li>any other observation that runs in a job, e.g. one the application creates with
 * Micrometer's Observation API (the future span): one line when it ends,
 * {@code Batch observation ended} (unless turned off or filtered out by name).</li>
 * </ul>
 * Start lines are logged at INFO. End lines are logged at INFO when the job or step
 * completed, at ERROR when it failed ({@code FAILED} or {@code UNKNOWN}), and at WARN
 * otherwise (e.g. {@code STOPPED}).
 * <p>
 * Item counts are not carried by the observations: they are taken from the
 * {@link StepExecution}, found through the step scope synchronization manager of the
 * thread that stops the step observation. Steps that emit no item-level observation
 * (steps built with the deprecated {@code chunk(size, transactionManager)} API, tasklet
 * steps, partition manager steps...) get counts but no timings.
 * <p>
 * <strong>Only jobs and steps that are Spring beans are logged.</strong> The handler logs
 * exactly what Spring Batch observes: jobs extending {@code AbstractJob} and steps
 * extending {@code AbstractStep} that have an observation registry, which Spring Batch's
 * {@code BatchObservabilityBeanPostProcessor} gives to the job and step beans. Each job
 * and step is judged on its own: a step bean run by a job that is not a bean is logged
 * without job lines.
 * <p>
 * <strong>Not logged:</strong> jobs and steps that are not beans (built inline in another
 * {@code @Bean} method, partition workers and steps of flows built that way, jobs built
 * and launched in code), unless their builder was given the registry with
 * {@code .observationRegistry(observationRegistry)}; a step obtained by calling its
 * {@code @Bean} method directly in a {@code proxyBeanMethods = false} configuration class
 * (a new instance, not the bean); and, although they are beans, custom {@code Job} and
 * {@code Step} implementations that don't extend {@code AbstractJob}/{@code AbstractStep},
 * jobs and steps built with {@code ObservationRegistry.NOOP} (Spring Batch 6.1+), jobs
 * and steps of a child application context without its own
 * {@code BatchObservabilityBeanPostProcessor}, beans created before the bean post
 * processors, and every job and step when the application has several
 * {@code ObservationRegistry} beans and none is primary. Also not logged: launches
 * rejected before a job execution runs, and steps a restart doesn't run. The handler adds
 * no instrumentation of its own.
 * <p>
 * <strong>The application's own instrumentation</strong> with Micrometer's Observation
 * API: each observation the application creates while a job runs, which Micrometer
 * Tracing would turn into a span, gets one line when it stops, {@code Batch observation
 * ended}, with its job, step, parent observation, duration, key-values (the future span
 * attributes) and failure; at INFO, or ERROR when it recorded an error. This includes
 * observations named by an {@code ObservationConvention} when they start (e.g. Spring's
 * {@code RestClient}), so the handler supports contexts with no name yet. The job and step
 * are those of its closest enclosing Spring Batch observation (a nested step registered on
 * the thread winning over the step containing it), of the launch for an {@code afterJob}
 * listener, else of Spring Batch's step and job scopes of the current thread, so these
 * lines are logged in jobs and steps that are not beans as well. The line carries the
 * correlation ids of the thread the observation started on, even when it stops on another
 * thread. Observations running in no job are ignored; so are the
 * key-values the application adds to Spring Batch's own observations, which change no
 * line. Lines the application logs meanwhile carry the correlation ids. See docs/observation-api.md,
 * "Using Micrometer's Observation API".
 * <p>
 * The status and exit code are the ones of the observation, i.e. after the
 * {@code afterStep} listeners for a step, but before the {@code afterJob} listeners for a
 * job: Spring Batch stops the job observation before calling them.
 * <p>
 * <strong>Correlation ids</strong> (unless turned off): the handler puts a generated
 * {@value CorrelationIds#JOB_KEY} and {@value CorrelationIds#STEP_KEY} in the SLF4J MDC
 * of the thread running a job or a step, from the start to the end of its observation,
 * and restores the previous values afterwards. Every line logged meanwhile on that thread
 * carries them: Spring Batch's lines, the application's lines and the starter's lines.
 * The job correlation id is created when {@code JobOperator.start(...)} launches the job
 * ({@code spring.batch.job.launch.count} observation), so that Spring Batch's launch and
 * completion lines carry it as well when the job runs on the launching thread. Items
 * processed on other threads get the ids of their step while they are processed.
 * <p>
 * The handler never throws: a failure to log is reported once and never fails a batch.
 */
public class BatchObservationLoggingHandler implements ObservationHandler<Observation.Context> {

	/** Name of the job observation. */
	public static final String JOB_OBSERVATION = "spring.batch.job";

	/** Name of the step observation. */
	public static final String STEP_OBSERVATION = "spring.batch.step";

	/** Name of the item read observation. */
	public static final String ITEM_READ_OBSERVATION = "spring.batch.item.read";

	/** Name of the item process observation. */
	public static final String ITEM_PROCESS_OBSERVATION = "spring.batch.item.process";

	/** Name of the chunk write observation. */
	public static final String CHUNK_WRITE_OBSERVATION = "spring.batch.chunk.write";

	/**
	 * Name of the observation of a job launch with {@code JobOperator.start(...)}. Only used
	 * for the correlation ids.
	 */
	public static final String LAUNCH_OBSERVATION = "spring.batch.job.launch.count";

	private static final String JOB_NAME = "spring.batch.job.name";

	private static final String JOB_INSTANCE_ID = "spring.batch.job.instanceId";

	private static final String JOB_EXECUTION_ID = "spring.batch.job.executionId";

	private static final String JOB_STATUS = "spring.batch.job.status";

	private static final String STEP_NAME = "spring.batch.step.name";

	private static final String STEP_JOB_NAME = "spring.batch.step.job.name";

	private static final String STEP_EXECUTION_ID = "spring.batch.step.executionId";

	private static final String STEP_TYPE = "spring.batch.step.type";

	private static final String STEP_STATUS = "spring.batch.step.status";

	/** Suffixes of the step name and status keys of item-level observations. */
	private static final String ITEM_STEP_NAME_SUFFIX = ".step.name";

	private static final String ITEM_STATUS_SUFFIX = ".status";

	private static final String ITEM_STATUS_SUCCESS = "SUCCESS";

	/** Execution context keys where steps store their type and tasklet type. */
	private static final String STEP_TYPE_KEY = "batch.stepType";

	private static final String TASKLET_TYPE_KEY = "batch.taskletType";

	private static final String LEGACY_CHUNK_TASKLET = "org.springframework.batch.core.step.item.ChunkOrientedTasklet";

	private static final String TASKLET_STEP = "org.springframework.batch.core.step.tasklet.TaskletStep";

	private static final String CHUNK_ORIENTED_STEP = "org.springframework.batch.core.step.item.ChunkOrientedStep";

	/** Steps whose failures only aggregate the failures of the steps they run. */
	private static final Set<String> CONTAINER_STEPS = Set.of("org.springframework.batch.core.partition.PartitionStep",
			"org.springframework.batch.core.job.flow.FlowStep");

	private static final String START_NANOS_KEY = BatchObservationLoggingHandler.class.getName() + ".startNanos";

	/** Observation context key of the job correlation id of a launch or a job. */
	private static final String JOB_CORRELATION_ID_KEY = BatchObservationLoggingHandler.class.getName()
			+ ".jobCorrelationId";

	/**
	 * Launch observation context key of the {@link LaunchClaim} of the job it launched: the
	 * first job observation that starts under it.
	 */
	private static final String LAUNCH_CLAIMED_KEY = BatchObservationLoggingHandler.class.getName()
			+ ".launchClaimed";

	/**
	 * Observation context key of the correlation ids an observation of the application
	 * started with, which its line carries.
	 */
	private static final String LINE_CORRELATION_IDS_KEY = BatchObservationLoggingHandler.class.getName()
			+ ".lineCorrelationIds";

	/** Observation context key of the MDC correlation ids to restore when it stops. */
	private static final String MDC_SNAPSHOT_KEY = BatchObservationLoggingHandler.class.getName() + ".mdcSnapshot";

	private static final int MAX_PARENT_DEPTH = 64;

	private static final Logger logger = LoggerFactory.getLogger(BatchObservationLoggingHandler.class);

	/**
	 * State of the running steps, by step name and execution id. Only used for items
	 * processed on threads where the step observation is not the current one.
	 */
	private final Map<String, RunningStep> runningSteps = new ConcurrentHashMap<>();

	/**
	 * The running job executions, by job name and execution id. Only used for a step that
	 * starts on a thread where the job observation is not the current one.
	 */
	private final Map<String, Map<Long, RunningJob>> runningJobs = new ConcurrentHashMap<>();

	private final boolean correlationIds;

	private final boolean applicationObservations;

	private final String[] applicationObservationIncludes;

	private final AtomicBoolean internalErrorReported = new AtomicBoolean();

	/**
	 * Creates a handler that also puts the job and step correlation ids in the MDC and
	 * logs the observations of the application.
	 */
	public BatchObservationLoggingHandler() {
		this(true);
	}

	/**
	 * Creates a handler that logs the observations of the application.
	 * @param correlationIds whether to put the job and step correlation ids in the MDC
	 */
	public BatchObservationLoggingHandler(boolean correlationIds) {
		this(correlationIds, true, List.of());
	}

	/**
	 * Creates a handler.
	 * @param correlationIds whether to put the job and step correlation ids in the MDC
	 * @param applicationObservations whether to log the observations the application
	 * creates while a job runs, one line each when it ends
	 * @param applicationObservationIncludes the names of the application observations to
	 * log, with {@code *} wildcards (e.g. {@code person.*}); all of them when empty
	 */
	public BatchObservationLoggingHandler(boolean correlationIds, boolean applicationObservations,
			List<String> applicationObservationIncludes) {
		this.correlationIds = correlationIds;
		this.applicationObservations = applicationObservations;
		this.applicationObservationIncludes = applicationObservationIncludes.toArray(String[]::new);
	}

	/**
	 * Where an observation of the application runs: the job and, when known, the step.
	 */
	private record BatchPlace(String jobName, String stepName) {

	}

	/** The job a launch observation launched. Compared by identity to claim a launch. */
	private record LaunchClaim(String jobName) {

	}

	/** A running job execution: its id and its correlation id. */
	private record RunningJob(Long executionId, String correlationId) {

	}

	@Override
	public boolean supportsContext(Observation.Context context) {
		String name = context.getName();
		if (name == null || !isSpringBatchObservation(name)) {
			// an observation of the application. Its name may still be unknown: an
			// observation created with an ObservationConvention (e.g. Spring's RestClient)
			// gets it when it starts, and a convention can also replace it then. So onStart
			// checks the name, and whether the observation runs in a job
			return this.applicationObservations && logger.isErrorEnabled();
		}
		if (LAUNCH_OBSERVATION.equals(name)) {
			return this.correlationIds;
		}
		// the correlation ids are useful even when the starter's own lines are turned off
		if (!this.correlationIds && !logger.isErrorEnabled()) {
			return false;
		}
		return switch (name) {
			case JOB_OBSERVATION, STEP_OBSERVATION, ITEM_READ_OBSERVATION, ITEM_PROCESS_OBSERVATION,
					CHUNK_WRITE_OBSERVATION ->
				true;
			default -> false;
		};
	}

	private static boolean isSpringBatchObservation(String name) {
		return name.startsWith("spring.batch.");
	}

	@Override
	public void onStart(Observation.Context context) {
		try {
			context.put(START_NANOS_KEY, System.nanoTime());
			String name = context.getName();
			if (name == null) {
				return;
			}
			switch (name) {
				case LAUNCH_OBSERVATION -> onLaunchStart(context);
				case JOB_OBSERVATION -> onJobStart(context);
				case STEP_OBSERVATION -> onStepStart(context);
				case ITEM_READ_OBSERVATION, ITEM_PROCESS_OBSERVATION, CHUNK_WRITE_OBSERVATION -> onItemStart(context);
				default -> onApplicationObservationStart(context);
			}
		}
		catch (RuntimeException | LinkageError ex) {
			reportInternalError(context, ex);
		}
	}

	// ---------------------------------------------------------------- observations of the application

	/**
	 * An observation of the application starts: it is logged when it stops if it runs in
	 * a job.
	 */
	private void onApplicationObservationStart(Observation.Context context) {
		String name = context.getName();
		if (!this.applicationObservations || name == null || isSpringBatchObservation(name)
				|| (this.applicationObservationIncludes.length > 0
						&& !PatternMatchUtils.simpleMatch(this.applicationObservationIncludes, name))) {
			return;
		}
		BatchPlace place = findBatchPlace(context);
		if (place != null) {
			context.put(BatchPlace.class, place);
			if (this.correlationIds) {
				// the ids of the thread where it starts: it may stop on another thread
				context.put(LINE_CORRELATION_IDS_KEY, CorrelationIds.snapshot());
			}
		}
	}

	/**
	 * Finds the job and step an observation of the application runs in: from its closest
	 * enclosing Spring Batch observation (step, item or job), else from Spring Batch's
	 * step or job scope of the current thread (items processed on other threads).
	 * {@code null} when it runs in no job.
	 */
	private static BatchPlace findBatchPlace(Observation.ContextView context) {
		ObservationView parent = context.getParentObservation();
		for (int depth = 0; parent != null && depth < MAX_PARENT_DEPTH; depth++) {
			Observation.ContextView parentContext = parent.getContextView();
			String parentName = parentContext.getName();
			if (STEP_OBSERVATION.equals(parentName)) {
				String jobName = lowCardinalityValue(parentContext, STEP_JOB_NAME);
				String stepName = lowCardinalityValue(parentContext, STEP_NAME);
				// in the afterStep listener or the item streams' close() of a step running
				// inside this one (a partition worker on the same thread, the step of a
				// FlowStep), that step's observation scope is closed, but the step is still
				// registered on the thread, above this one
				BatchPlace step = stepOfThread();
				if (step != null && step.jobName().equals(jobName) && !step.stepName().equals(stepName)) {
					return step;
				}
				return new BatchPlace(jobName, stepName);
			}
			if (ITEM_READ_OBSERVATION.equals(parentName) || ITEM_PROCESS_OBSERVATION.equals(parentName)
					|| CHUNK_WRITE_OBSERVATION.equals(parentName)) {
				return new BatchPlace(lowCardinalityValue(parentContext, parentName + ".job.name"),
						lowCardinalityValue(parentContext, parentName + ITEM_STEP_NAME_SUFFIX));
			}
			if (JOB_OBSERVATION.equals(parentName)) {
				// in an afterStep listener, the job's observation is the current one, but
				// the step is still running; so is a step that has no observation of its own
				String jobName = lowCardinalityValue(parentContext, JOB_NAME);
				BatchPlace step = stepOfThread();
				return (step != null && step.jobName().equals(jobName)) ? step : new BatchPlace(jobName, null);
			}
			if (LAUNCH_OBSERVATION.equals(parentName)) {
				// in an afterJob listener, the job's observation has stopped; its launch is
				// the current one. The launched job is recorded on it, because Spring Batch's
				// scopes can name another job: the job step that launched it, or, with the
				// in-memory repository, a job whose execution has the same id
				LaunchClaim claim = parentContext.get(LAUNCH_CLAIMED_KEY);
				if (claim != null) {
					return new BatchPlace(claim.jobName(), null);
				}
				break;
			}
			parent = parentContext.getParentObservation();
		}
		BatchPlace step = stepOfThread();
		if (step != null) {
			return step;
		}
		JobContext jobContext = JobSynchronizationManager.getContext();
		if (jobContext != null) {
			return new BatchPlace(jobContext.getJobExecution().getJobInstance().getJobName(), null);
		}
		return null;
	}

	/** The step running on the current thread, from Spring Batch's step scope. */
	private static BatchPlace stepOfThread() {
		StepContext stepContext = StepSynchronizationManager.getContext();
		if (stepContext == null) {
			return null;
		}
		StepExecution stepExecution = stepContext.getStepExecution();
		return new BatchPlace(stepExecution.getJobExecution().getJobInstance().getJobName(),
				stepExecution.getStepName());
	}

	/** The fields of an observation line, which the observation's key-values must not shadow. */
	private static final Set<String> OBSERVATION_LINE_FIELDS = Set.of("job", "step", "observation",
			"contextualName", "parent", "duration", "failure");

	/**
	 * Logs an observation of the application that ran in a job, like a span: its name,
	 * where it ran, its parent, its duration, its key-values and its failure.
	 */
	private void logApplicationObservation(Observation.Context context, long durationNanos) {
		BatchPlace place = context.get(BatchPlace.class);
		if (place == null) {
			return;
		}
		Throwable error = context.getError();
		Level level = (error != null) ? Level.ERROR : Level.INFO;
		if (!isEnabled(level)) {
			return;
		}
		LogLine line = new LogLine("Batch observation ended:").add("job", place.jobName())
			.addIfNotNull("step", place.stepName())
			.add("observation", context.getName());
		String contextualName = context.getContextualName();
		if (contextualName != null && !contextualName.equals(context.getName())) {
			line.add("contextualName", contextualName);
		}
		ObservationView parent = context.getParentObservation();
		line.addIfNotNull("parent", (parent != null) ? parent.getContextView().getName() : null)
			.add("duration", LogLine.formatDuration(durationNanos));
		for (KeyValue keyValue : context.getLowCardinalityKeyValues()) {
			addKeyValue(line, keyValue);
		}
		for (KeyValue keyValue : context.getHighCardinalityKeyValues()) {
			addKeyValue(line, keyValue);
		}
		if (error != null) {
			line.add("failure", LogLine.describeFailure(error, 1));
		}
		CorrelationIds.Snapshot ids = context.get(LINE_CORRELATION_IDS_KEY);
		CorrelationIds.Snapshot current = (ids != null) ? CorrelationIds.snapshot() : null;
		if (ids == null || ids.equals(current)) {
			log(level, line);
			return;
		}
		// it stops on another thread than the one it started on: log with its own ids
		ids.restore();
		try {
			log(level, line);
		}
		finally {
			current.restore();
		}
	}

	private static void addKeyValue(LogLine line, KeyValue keyValue) {
		String key = safeKey(keyValue.getKey());
		line.add(OBSERVATION_LINE_FIELDS.contains(key) ? "attr." + key : key, keyValue.getValue());
	}

	/** A key-value's key as one token of the line: no space, control character, '=' or '"'. */
	private static String safeKey(String key) {
		if (key.isEmpty()) {
			return "_";
		}
		StringBuilder safe = new StringBuilder(key.length());
		for (int i = 0; i < key.length(); i++) {
			char c = key.charAt(i);
			boolean separator = Character.isWhitespace(c) || Character.isSpaceChar(c) || Character.isISOControl(c)
					|| c == '=' || c == '"';
			safe.append(separator ? '_' : c);
		}
		return safe.toString();
	}

	/**
	 * A launch with {@code JobOperator.start(...)}: the job correlation id is created
	 * here, so that Spring Batch's launch and completion lines carry it too.
	 */
	private void onLaunchStart(Observation.Context context) {
		String jobCorrelationId = CorrelationIds.generate();
		context.put(JOB_CORRELATION_ID_KEY, jobCorrelationId);
		enterCorrelation(context, jobCorrelationId, null);
	}

	private void onJobStart(Observation.Context context) {
		String jobName = lowCardinalityValue(context, JOB_NAME);
		Long jobExecutionId = parseId(highCardinalityValue(context, JOB_EXECUTION_ID));
		String jobCorrelationId = null;
		// claimed even without correlation ids: it also tells which job an afterJob
		// listener belongs to
		Observation.ContextView launch = claimLaunch(context, jobName);
		if (this.correlationIds) {
			jobCorrelationId = (launch != null) ? launch.get(JOB_CORRELATION_ID_KEY) : null;
			if (jobCorrelationId == null) {
				jobCorrelationId = CorrelationIds.generate();
			}
			context.put(JOB_CORRELATION_ID_KEY, jobCorrelationId);
			enterCorrelation(context, jobCorrelationId, null);
		}
		if (jobName != null && jobExecutionId != null) {
			this.runningJobs.computeIfAbsent(jobName, (name) -> new ConcurrentHashMap<>())
				.put(jobExecutionId, new RunningJob(jobExecutionId, jobCorrelationId));
		}
		if (logger.isInfoEnabled()) {
			logger.info(new LogLine("Batch job started:").add("job", jobName)
				.add("jobInstanceId", highCardinalityValue(context, JOB_INSTANCE_ID))
				.add("jobExecutionId", jobExecutionId)
				.addIfNotNull("jobCorrelationId", jobCorrelationId)
				.toString());
		}
	}

	/**
	 * Claims the launch observation that runs a job, and returns it, with the correlation
	 * id it holds when correlation ids are on. {@code null} when the job was launched
	 * another way or on another thread. The child job of a job step claims its own launch.
	 * A launch runs a single job: a job started while it is still open, e.g. with
	 * {@code startNextInstance(...)} from the {@code afterJob} listener of the launched job,
	 * doesn't get it.
	 */
	private static Observation.ContextView claimLaunch(Observation.ContextView jobContext, String jobName) {
		ObservationView parent = jobContext.getParentObservation();
		for (int depth = 0; parent != null && depth < MAX_PARENT_DEPTH; depth++) {
			Observation.ContextView parentContext = parent.getContextView();
			if (JOB_OBSERVATION.equals(parentContext.getName())) {
				return null;
			}
			if (LAUNCH_OBSERVATION.equals(parentContext.getName())) {
				if (parentContext instanceof Observation.Context launch) {
					LaunchClaim claim = new LaunchClaim(jobName);
					if (launch.computeIfAbsent(LAUNCH_CLAIMED_KEY, (key) -> claim) != claim) {
						return null;
					}
				}
				return parentContext;
			}
			parent = parentContext.getParentObservation();
		}
		return null;
	}

	private void onStepStart(Observation.Context context) {
		String stepName = lowCardinalityValue(context, STEP_NAME);
		Long stepExecutionId = parseId(highCardinalityValue(context, STEP_EXECUTION_ID));
		String jobName = lowCardinalityValue(context, STEP_JOB_NAME);
		RunningJob job = findRunningJob(context, jobName);
		String jobCorrelationId = null;
		String stepCorrelationId = null;
		if (this.correlationIds) {
			// the step of a job that is not observed keeps the id of the job's launch
			jobCorrelationId = (job != null && job.correlationId() != null) ? job.correlationId()
					: MDC.get(CorrelationIds.JOB_KEY);
			stepCorrelationId = CorrelationIds.generate();
			enterCorrelation(context, jobCorrelationId, stepCorrelationId);
		}
		RunningStep running = new RunningStep(jobCorrelationId, stepCorrelationId);
		context.put(RunningStep.class, running);
		String key = runningStepKey(stepName, stepExecutionId);
		if (key != null) {
			this.runningSteps.put(key, running);
		}
		if (logger.isInfoEnabled()) {
			logger.info(new LogLine("Batch step started:").add("job", jobName)
				.add("step", stepName)
				.add("jobExecutionId", (job != null) ? job.executionId() : null)
				.add("stepExecutionId", stepExecutionId)
				.addIfNotNull("stepCorrelationId", stepCorrelationId)
				.toString());
		}
	}

	/**
	 * Finds the job execution of a step that starts. Spring Batch starts the step
	 * observation before it registers the step in the step scope, so it is taken from the
	 * enclosing job observation of the same job, else from the job scope of the current
	 * thread, else from the only running execution of that job (a partition worker or a
	 * split step on another thread).
	 */
	private RunningJob findRunningJob(Observation.ContextView stepContext, String jobName) {
		if (jobName == null) {
			return null;
		}
		ObservationView parent = stepContext.getParentObservation();
		for (int depth = 0; parent != null && depth < MAX_PARENT_DEPTH; depth++) {
			Observation.ContextView parentContext = parent.getContextView();
			if (JOB_OBSERVATION.equals(parentContext.getName())
					&& jobName.equals(lowCardinalityValue(parentContext, JOB_NAME))) {
				return new RunningJob(parseId(highCardinalityValue(parentContext, JOB_EXECUTION_ID)),
						parentContext.get(JOB_CORRELATION_ID_KEY));
			}
			parent = parentContext.getParentObservation();
		}
		Map<Long, RunningJob> running = this.runningJobs.get(jobName);
		JobContext jobContext = JobSynchronizationManager.getContext();
		if (jobContext != null && jobName.equals(jobContext.getJobExecution().getJobInstance().getJobName())) {
			long jobExecutionId = jobContext.getJobExecution().getId();
			RunningJob known = (running != null) ? running.get(jobExecutionId) : null;
			return (known != null) ? known : new RunningJob(jobExecutionId, null);
		}
		if (running != null && running.size() == 1) {
			for (RunningJob job : running.values()) {
				return job;
			}
		}
		return null;
	}

	/**
	 * An item-level observation: on a thread other than the step's (items processed
	 * concurrently), the item gets the correlation ids of its step while it runs.
	 */
	private void onItemStart(Observation.Context context) {
		if (!this.correlationIds) {
			return;
		}
		RunningStep step = findRunningStep(context);
		if (step == null) {
			return;
		}
		context.put(RunningStep.class, step);
		if (step.stepCorrelationId != null && !step.stepCorrelationId.equals(MDC.get(CorrelationIds.STEP_KEY))) {
			enterCorrelation(context, step.jobCorrelationId, step.stepCorrelationId);
		}
	}

	/**
	 * Puts correlation ids in the MDC of the current thread, and keeps the previous ones
	 * in the observation, to restore them when it stops.
	 */
	private static void enterCorrelation(Observation.Context context, String jobCorrelationId,
			String stepCorrelationId) {
		context.put(MDC_SNAPSHOT_KEY, CorrelationIds.snapshot());
		CorrelationIds.set(jobCorrelationId, stepCorrelationId);
	}

	/** Restores the correlation ids the current thread had when the observation started. */
	private void leaveCorrelation(Observation.Context context) {
		try {
			CorrelationIds.Snapshot snapshot = context.get(MDC_SNAPSHOT_KEY);
			if (snapshot != null) {
				snapshot.restore();
			}
		}
		catch (RuntimeException | LinkageError ex) {
			reportInternalError(context, ex);
		}
	}

	@Override
	public void onStop(Observation.Context context) {
		try {
			long durationNanos = elapsedNanos(context);
			String name = context.getName();
			if (name == null) {
				return;
			}
			switch (name) {
				case JOB_OBSERVATION -> onJobStop(context, durationNanos);
				case STEP_OBSERVATION -> onStepStop(context, durationNanos);
				case ITEM_READ_OBSERVATION -> recordItemTiming(context, durationNanos, ItemPhase.READ);
				case ITEM_PROCESS_OBSERVATION -> recordItemTiming(context, durationNanos, ItemPhase.PROCESS);
				case CHUNK_WRITE_OBSERVATION -> recordItemTiming(context, durationNanos, ItemPhase.WRITE);
				default -> logApplicationObservation(context, durationNanos);
			}
		}
		catch (RuntimeException | LinkageError ex) {
			reportInternalError(context, ex);
		}
		finally {
			// after the job or step line was logged, which carries the ids
			leaveCorrelation(context);
		}
	}

	// ---------------------------------------------------------------- job

	private void onJobStop(Observation.Context context, long durationNanos) {
		String jobName = lowCardinalityValue(context, JOB_NAME);
		Long jobExecutionId = parseId(highCardinalityValue(context, JOB_EXECUTION_ID));
		JobExecution jobExecution = findJobExecution(context, jobName, jobExecutionId);
		try {
			logJobEnd(context, durationNanos, jobName, jobExecutionId, jobExecution);
		}
		finally {
			if (jobName != null && jobExecutionId != null) {
				this.runningJobs.computeIfPresent(jobName, (name, jobs) -> {
					jobs.remove(jobExecutionId);
					return jobs.isEmpty() ? null : jobs;
				});
			}
			if (jobExecution != null) {
				// a step observation that was started but never stopped (Spring Batch
				// fails before its try block) must not stay in the map
				for (StepExecution stepExecution : jobExecution.getStepExecutions()) {
					this.runningSteps.remove(runningStepKey(stepExecution.getStepName(), stepExecution.getId()));
				}
			}
		}
	}

	private void logJobEnd(Observation.Context context, long durationNanos, String jobName, Long jobExecutionId,
			JobExecution jobExecution) {
		BatchStatus status = (jobExecution != null) ? jobExecution.getStatus() : null;
		String exitCode = lowCardinalityValue(context, JOB_STATUS);
		if (exitCode == null && jobExecution != null) {
			exitCode = jobExecution.getExitStatus().getExitCode();
		}
		LogLine line = new LogLine("Batch job ended:").add("job", jobName)
			.add("jobInstanceId", highCardinalityValue(context, JOB_INSTANCE_ID))
			.add("jobExecutionId", jobExecutionId)
			.add("status", status)
			.add("exitCode", exitCode)
			.add("duration", LogLine.formatDuration(durationNanos));

		String failure = null;
		if (jobExecution != null) {
			List<StepExecution> stepExecutions = new ArrayList<>(jobExecution.getStepExecutions());
			line.add("steps", stepExecutions.size());
			StepExecution failedStep = firstStep(stepExecutions, BatchStatus.FAILED, BatchStatus.UNKNOWN);
			StepExecution stoppedStep = (failedStep == null) ? firstStep(stepExecutions, BatchStatus.STOPPED) : null;
			line.addIfNotNull("failedStep", (failedStep != null) ? failedStep.getStepName() : null);
			line.addIfNotNull("stoppedStep", (stoppedStep != null) ? stoppedStep.getStepName() : null);
			failure = describeJobFailure(jobExecution, stepExecutions, failedStep);
		}
		else if (context.getError() != null) {
			failure = LogLine.describeFailure(context.getError(), 1);
		}
		line.addIfNotNull("failure", failure);
		log(level(status, exitCode, failure), line);
	}

	/**
	 * Finds the job execution of a job observation: the one recorded by its steps when
	 * they ended (see {@link #rememberJobExecution}), else the one of the job scope of
	 * the current thread if its name and id match. The id alone is not enough: the
	 * resourceless job repository gives the same id to every job execution.
	 */
	private static JobExecution findJobExecution(Observation.Context context, String jobName, Long jobExecutionId) {
		if (jobExecutionId == null) {
			return null;
		}
		JobExecution recorded = context.get(JobExecution.class);
		if (recorded != null && recorded.getId() == jobExecutionId) {
			return recorded;
		}
		JobContext jobContext = JobSynchronizationManager.getContext();
		if (jobContext != null) {
			JobExecution jobExecution = jobContext.getJobExecution();
			if (jobExecution.getId() == jobExecutionId
					&& jobExecution.getJobInstance().getJobName().equals(jobName)) {
				return jobExecution;
			}
		}
		return null;
	}

	/**
	 * Picks the failure to show for a job: the first one of the failed step reported on
	 * the line, else the job's own failures, else any step's. The failures of a stop
	 * ({@link JobInterruptedException}) are not failures and are left out.
	 */
	private static String describeJobFailure(JobExecution jobExecution, List<StepExecution> stepExecutions,
			StepExecution failedStep) {
		Set<Throwable> failures = Collections.newSetFromMap(new IdentityHashMap<>());
		List<Throwable> ordered = new ArrayList<>();
		if (failedStep != null) {
			addFailures(failedStep.getFailureExceptions(), failures, ordered);
		}
		addFailures(jobExecution.getFailureExceptions(), failures, ordered);
		for (StepExecution stepExecution : stepExecutions) {
			addFailures(stepExecution.getFailureExceptions(), failures, ordered);
		}
		return ordered.isEmpty() ? null : LogLine.describeFailure(ordered.get(0), ordered.size());
	}

	private static void addFailures(List<Throwable> candidates, Set<Throwable> failures, List<Throwable> ordered) {
		for (Throwable candidate : candidates) {
			if (!(candidate instanceof JobInterruptedException) && failures.add(candidate)) {
				ordered.add(candidate);
			}
		}
	}

	/**
	 * The first step with one of the given statuses, preferring the steps that do the
	 * work over the partition and flow steps that only report the failures of their
	 * steps.
	 */
	private static StepExecution firstStep(List<StepExecution> stepExecutions, BatchStatus... statuses) {
		StepExecution container = null;
		for (StepExecution stepExecution : stepExecutions) {
			if (hasStatus(stepExecution, statuses)) {
				// Spring Batch records the step type only when the step's work starts: a step
				// that failed before (in beforeStep, or opening a reader) has none
				Object stepType = stepExecution.getExecutionContext().get(STEP_TYPE_KEY);
				if (!(stepType instanceof String type && CONTAINER_STEPS.contains(type))) {
					return stepExecution;
				}
				if (container == null) {
					container = stepExecution;
				}
			}
		}
		return container;
	}

	private static boolean hasStatus(StepExecution stepExecution, BatchStatus... statuses) {
		for (BatchStatus status : statuses) {
			if (status == stepExecution.getStatus()) {
				return true;
			}
		}
		return false;
	}

	// ---------------------------------------------------------------- step

	private void onStepStop(Observation.Context context, long durationNanos) {
		String stepName = lowCardinalityValue(context, STEP_NAME);
		Long stepExecutionId = parseId(highCardinalityValue(context, STEP_EXECUTION_ID));
		RunningStep timings = context.get(RunningStep.class);
		try {
			StepExecution stepExecution = findStepExecution(stepName, stepExecutionId);
			if (stepExecution != null) {
				rememberJobExecution(context, stepExecution.getJobExecution());
			}
			logStepEnd(context, durationNanos, stepExecutionId, stepExecution, timings);
		}
		finally {
			String key = runningStepKey(stepName, stepExecutionId);
			if (key != null && timings != null) {
				this.runningSteps.remove(key, timings);
			}
		}
	}

	/**
	 * Records the job execution of a step in the closest enclosing job observation of
	 * the same job, so that the job line uses it.
	 */
	private static void rememberJobExecution(Observation.ContextView stepContext, JobExecution jobExecution) {
		String jobName = jobExecution.getJobInstance().getJobName();
		ObservationView parent = stepContext.getParentObservation();
		for (int depth = 0; parent != null && depth < MAX_PARENT_DEPTH; depth++) {
			Observation.ContextView parentContext = parent.getContextView();
			if (JOB_OBSERVATION.equals(parentContext.getName())
					&& jobName.equals(lowCardinalityValue(parentContext, JOB_NAME))) {
				if (parentContext instanceof Observation.Context mutableContext) {
					mutableContext.put(JobExecution.class, jobExecution);
				}
				return;
			}
			parent = parentContext.getParentObservation();
		}
	}

	/**
	 * Logs the single line of a step: its outcome, its item counts and timings, and its
	 * failure last, as it can be long.
	 */
	private void logStepEnd(Observation.Context context, long durationNanos, Long stepExecutionId,
			StepExecution stepExecution, RunningStep timings) {
		BatchStatus status = (stepExecution != null) ? stepExecution.getStatus() : null;
		String exitCode = lowCardinalityValue(context, STEP_STATUS);
		if (exitCode == null && stepExecution != null) {
			exitCode = stepExecution.getExitStatus().getExitCode();
		}
		String failure = null;
		if (stepExecution != null) {
			List<Throwable> failures = new ArrayList<>();
			addFailures(stepExecution.getFailureExceptions(), Collections.newSetFromMap(new IdentityHashMap<>()),
					failures);
			if (!failures.isEmpty()) {
				failure = LogLine.describeFailure(failures.get(0), failures.size());
			}
		}
		else if (context.getError() != null) {
			failure = LogLine.describeFailure(context.getError(), 1);
		}
		Level level = level(status, exitCode, failure);
		if (!isEnabled(level)) {
			return;
		}
		LogLine line = new LogLine("Batch step ended:").add("job", lowCardinalityValue(context, STEP_JOB_NAME))
			.add("step", lowCardinalityValue(context, STEP_NAME))
			.add("jobExecutionId", (stepExecution != null) ? stepExecution.getJobExecution().getId() : null)
			.add("stepExecutionId", stepExecutionId)
			.add("status", status)
			.add("exitCode", exitCode)
			.add("duration", LogLine.formatDuration(durationNanos));
		addItems(line, context, stepExecution, timings);
		line.addIfNotNull("failure", failure);
		log(level, line);
	}

	/** Adds the item counts of the step execution and the item timings of the step. */
	private static void addItems(LogLine line, Observation.Context context, StepExecution stepExecution,
			RunningStep timings) {
		if (stepExecution != null) {
			line.add("readCount", stepExecution.getReadCount())
				.add("filterCount", stepExecution.getFilterCount())
				.add("writeCount", stepExecution.getWriteCount())
				.add("readSkipCount", stepExecution.getReadSkipCount())
				.add("processSkipCount", stepExecution.getProcessSkipCount())
				.add("writeSkipCount", stepExecution.getWriteSkipCount())
				.add("commitCount", stepExecution.getCommitCount())
				.add("rollbackCount", stepExecution.getRollbackCount());
		}
		else {
			line.add("counts", "unavailable");
		}
		if (timings != null && timings.hasObservations()) {
			addPhase(line, "read", timings.read);
			addPhase(line, "process", timings.process);
			addPhase(line, "write", timings.write);
		}
		else {
			line.add("itemTimings", "n/a").add("reason", noTimingsReason(context, stepExecution));
		}
	}

	/**
	 * Adds the timing of a phase. A phase without any observation (none happened, or its
	 * observations are disabled, e.g. by {@code management.observations.enable.*}) has no
	 * time rather than a zero time.
	 */
	private static void addPhase(LogLine line, String phase, RunningStep.Phase timings) {
		long count = timings.count();
		line.add(phase + "Time", (count > 0) ? LogLine.formatDuration(timings.totalNanos()) : "n/a")
			.add(phase + "Calls", count);
		if (timings.errors() > 0) {
			line.add(phase + "Errors", timings.errors());
		}
	}

	private static String noTimingsReason(Observation.Context context, StepExecution stepExecution) {
		String stepType = lowCardinalityValue(context, STEP_TYPE);
		if (TASKLET_STEP.equals(stepType)) {
			Object taskletType = (stepExecution != null) ? stepExecution.getExecutionContext().get(TASKLET_TYPE_KEY)
					: null;
			if (LEGACY_CHUNK_TASKLET.equals(taskletType)) {
				return "chunk step built with the deprecated chunk(size, transactionManager) API,"
						+ " which emits no item-level observations";
			}
			return "tasklet step, which emits no item-level observations";
		}
		if (CHUNK_ORIENTED_STEP.equals(stepType)) {
			return "no item-level observation recorded for this step";
		}
		return simpleName(stepType) + " emits no item-level observations";
	}

	/**
	 * Finds the step execution of a step observation: Spring Batch stops the step
	 * observation before releasing the step scope of the thread running the step.
	 */
	private static StepExecution findStepExecution(String stepName, Long stepExecutionId) {
		if (stepExecutionId == null) {
			return null;
		}
		StepContext stepContext = StepSynchronizationManager.getContext();
		if (stepContext != null && matches(stepContext.getStepExecution(), stepName, stepExecutionId)) {
			return stepContext.getStepExecution();
		}
		JobContext jobContext = JobSynchronizationManager.getContext();
		if (jobContext != null) {
			for (StepExecution stepExecution : jobContext.getJobExecution().getStepExecutions()) {
				if (matches(stepExecution, stepName, stepExecutionId)) {
					return stepExecution;
				}
			}
		}
		return null;
	}

	private static boolean matches(StepExecution stepExecution, String stepName, long stepExecutionId) {
		return stepExecution.getId() == stepExecutionId
				&& (stepName == null || stepName.equals(stepExecution.getStepName()));
	}

	// ---------------------------------------------------------------- items

	private enum ItemPhase {

		READ, PROCESS, WRITE

	}

	private void recordItemTiming(Observation.Context context, long durationNanos, ItemPhase phase) {
		// found when the item observation started, if the correlation ids are on
		RunningStep timings = context.get(RunningStep.class);
		if (timings == null) {
			timings = findRunningStep(context);
		}
		if (timings == null) {
			return;
		}
		RunningStep.Phase target = switch (phase) {
			case READ -> timings.read;
			case PROCESS -> timings.process;
			case WRITE -> timings.write;
		};
		// Spring Batch sets the status to SUCCESS on success, and rethrows a fatal read or
		// process error before setting any status or error
		boolean failed = context.getError() != null
				|| !ITEM_STATUS_SUCCESS.equals(lowCardinalityValue(context, context.getName() + ITEM_STATUS_SUFFIX));
		target.record(durationNanos, failed);
	}

	/**
	 * Finds the step that emitted an item-level observation: the closest enclosing step
	 * observation with the same step name (the item observation is opened while the step
	 * observation is in scope), or, when items are processed on another thread without
	 * context propagation, the step registered in the step scope of the current thread.
	 */
	private RunningStep findRunningStep(Observation.Context context) {
		String stepName = lowCardinalityValue(context, context.getName() + ITEM_STEP_NAME_SUFFIX);
		ObservationView parent = context.getParentObservation();
		for (int depth = 0; parent != null && depth < MAX_PARENT_DEPTH; depth++) {
			Observation.ContextView parentContext = parent.getContextView();
			if (STEP_OBSERVATION.equals(parentContext.getName())) {
				RunningStep timings = parentContext.get(RunningStep.class);
				if (timings != null
						&& (stepName == null || stepName.equals(lowCardinalityValue(parentContext, STEP_NAME)))) {
					return timings;
				}
			}
			parent = parentContext.getParentObservation();
		}
		StepContext stepContext = StepSynchronizationManager.getContext();
		if (stepContext != null) {
			StepExecution stepExecution = stepContext.getStepExecution();
			return this.runningSteps.get(runningStepKey(stepExecution.getStepName(), stepExecution.getId()));
		}
		return null;
	}

	// ---------------------------------------------------------------- helpers

	/**
	 * Key of a running step. The step name is part of it because the resourceless job
	 * repository can give the same id to steps running concurrently.
	 */
	private static String runningStepKey(String stepName, Long stepExecutionId) {
		return (stepExecutionId != null) ? stepExecutionId + "#" + stepName : null;
	}

	private enum Level {

		INFO, WARN, ERROR

	}

	/**
	 * The level of a job or step line: INFO when completed, ERROR when failed, WARN
	 * otherwise (e.g. stopped). Without an execution, the exit code and failure decide.
	 */
	private static Level level(BatchStatus status, String exitCode, String failure) {
		if (status != null) {
			return switch (status) {
				case COMPLETED -> Level.INFO;
				case FAILED, UNKNOWN -> Level.ERROR;
				default -> Level.WARN;
			};
		}
		if (failure != null || "FAILED".equals(exitCode) || "UNKNOWN".equals(exitCode)) {
			return Level.ERROR;
		}
		return ("COMPLETED".equals(exitCode) || "NOOP".equals(exitCode)) ? Level.INFO : Level.WARN;
	}

	private static boolean isEnabled(Level level) {
		return switch (level) {
			case INFO -> logger.isInfoEnabled();
			case WARN -> logger.isWarnEnabled();
			case ERROR -> logger.isErrorEnabled();
		};
	}

	private static void log(Level level, LogLine line) {
		switch (level) {
			case INFO -> logger.info(line.toString());
			case WARN -> logger.warn(line.toString());
			case ERROR -> logger.error(line.toString());
		}
	}

	private static long elapsedNanos(Observation.Context context) {
		Long start = context.get(START_NANOS_KEY);
		return (start != null) ? System.nanoTime() - start : -1;
	}

	private static String lowCardinalityValue(Observation.ContextView context, String key) {
		KeyValue keyValue = context.getLowCardinalityKeyValue(key);
		return (keyValue != null) ? keyValue.getValue() : null;
	}

	private static String highCardinalityValue(Observation.ContextView context, String key) {
		KeyValue keyValue = context.getHighCardinalityKeyValue(key);
		return (keyValue != null) ? keyValue.getValue() : null;
	}

	private static Long parseId(String value) {
		if (value == null) {
			return null;
		}
		try {
			return Long.valueOf(value);
		}
		catch (NumberFormatException ex) {
			return null;
		}
	}

	private static String simpleName(String className) {
		if (className == null) {
			return "this step type";
		}
		return className.substring(className.lastIndexOf('.') + 1);
	}

	private void reportInternalError(Observation.Context context, Throwable ex) {
		if (this.internalErrorReported.compareAndSet(false, true)) {
			logger.warn("Unable to log Spring Batch observation '" + context.getName()
					+ "' (further errors are logged at DEBUG level)", ex);
		}
		else if (logger.isDebugEnabled()) {
			logger.debug("Unable to log Spring Batch observation '" + context.getName() + "'", ex);
		}
	}

}
