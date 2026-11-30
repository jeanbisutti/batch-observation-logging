package com.example.batch.sample;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.springframework.stereotype.Component;

/**
 * Stands for the database the imported persons go to.
 */
@Component
public class PersonStore {

	private final List<Person> persons = new CopyOnWriteArrayList<>();

	public void saveAll(List<? extends Person> persons) {
		this.persons.addAll(persons);
	}

	public List<Person> findAll() {
		return List.copyOf(this.persons);
	}

}
