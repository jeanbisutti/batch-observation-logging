package com.example.batch.sample;

import io.micrometer.observation.ObservationRegistry;

import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.infrastructure.item.file.FlatFileItemReader;
import org.springframework.batch.infrastructure.item.file.builder.FlatFileItemReaderBuilder;
import org.springframework.batch.infrastructure.item.support.ListItemReader;
import org.springframework.batch.infrastructure.support.transaction.ResourcelessTransactionManager;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * A plain Spring Batch job: nothing here refers to the logging starter.
 * <ol>
 * <li>{@code importPersons} reads {@code persons.csv}, filters out minors and stores the
 * adults. It uses the chunk-oriented step of Spring Batch 6, which emits item-level
 * observations. It also shows how an application uses Micrometer's Observation API with
 * the starter: {@link PersonStoreWriter} creates an observation of its own, a span once
 * Micrometer Tracing is on, which the starter logs today; and {@link ImportStepListener}
 * adds a key-value to Spring Batch's step observation.</li>
 * <li>{@code exportPersons} exports the stored persons. It is built with the deprecated
 * {@code chunk(size, transactionManager)} API, which emits no item-level observation.
 * With the {@code simulateFailure=true} job parameter, its second chunk fails.</li>
 * </ol>
 */
@Configuration(proxyBeanMethods = false)
public class PersonImportJobConfiguration {

	private static final String PERSONS_FILE = "persons.csv";

	private final PlatformTransactionManager transactionManager = new ResourcelessTransactionManager();

	@Bean
	Job personImportJob(JobRepository jobRepository, Step importPersons, Step exportPersons) {
		return new JobBuilder("personImportJob", jobRepository).start(importPersons).next(exportPersons).build();
	}

	@Bean
	Step importPersons(JobRepository jobRepository, PersonStore store, ObservationRegistry observationRegistry) {
		return new StepBuilder("importPersons", jobRepository).<Person, Person>chunk(5)
			.transactionManager(this.transactionManager)
			.reader(personReader())
			.processor((person) -> person.isAdult() ? person.normalized() : null)
			.writer(new PersonStoreWriter(store, observationRegistry))
			.listener(new ImportStepListener(observationRegistry, PERSONS_FILE))
			.build();
	}

	@Bean
	@SuppressWarnings("removal") // deliberately the legacy API, to show it is handled
	Step exportPersons(JobRepository jobRepository, ListItemReader<Person> storedPersonReader,
			ExportWriter exportWriter) {
		return new StepBuilder("exportPersons", jobRepository).<Person, Person>chunk(3, this.transactionManager)
			.reader(storedPersonReader)
			.writer(exportWriter)
			.build();
	}

	private FlatFileItemReader<Person> personReader() {
		return new FlatFileItemReaderBuilder<Person>().name("personReader")
			.resource(new ClassPathResource(PERSONS_FILE))
			.linesToSkip(1)
			.delimited()
			.names("firstName", "lastName", "age")
			.targetType(Person.class)
			.build();
	}

	@Bean
	@StepScope
	ListItemReader<Person> storedPersonReader(PersonStore store) {
		return new ListItemReader<>(store.findAll());
	}

	@Bean
	@StepScope
	ExportWriter exportWriter(@Value("#{jobParameters['simulateFailure']}") String simulateFailure) {
		return new ExportWriter(Boolean.parseBoolean(simulateFailure));
	}

}
