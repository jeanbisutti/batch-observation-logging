package com.example.batch.sample;

/**
 * A person read from {@code persons.csv}.
 */
public record Person(String firstName, String lastName, int age) {

	boolean isAdult() {
		return this.age >= 18;
	}

	Person normalized() {
		return new Person(this.firstName.strip(), this.lastName.strip().toUpperCase(), this.age);
	}

}
