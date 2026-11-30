package com.example.batch.sample;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Runs {@code personImportJob} at startup. Job parameters are given as
 * {@code name=value} arguments, e.g. {@code simulateFailure=true}.
 */
@SpringBootApplication
public class SampleBatchApplication {

	public static void main(String[] args) {
		System.exit(SpringApplication.exit(SpringApplication.run(SampleBatchApplication.class, args)));
	}

}
