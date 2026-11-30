package com.example.batch.observation.logging;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Locale;
import java.util.Set;

/**
 * Builds a single-line, {@code key=value} formatted log message. Values containing
 * spaces, quotes, {@code =} or line breaks are quoted and escaped so that every message
 * stays on one line.
 */
final class LogLine {

	private static final int MAX_VALUE_LENGTH = 1000;

	private final StringBuilder text;

	LogLine(String message) {
		this.text = new StringBuilder(160).append(message);
	}

	LogLine add(String key, Object value) {
		this.text.append(' ').append(key).append('=').append(format(value));
		return this;
	}

	LogLine addIfNotNull(String key, Object value) {
		return (value != null) ? add(key, value) : this;
	}

	@Override
	public String toString() {
		return this.text.toString();
	}

	private static String format(Object value) {
		if (value == null) {
			return "n/a";
		}
		String text = value.toString();
		if (text.length() > MAX_VALUE_LENGTH) {
			text = text.substring(0, MAX_VALUE_LENGTH) + "...";
		}
		return needsQuotes(text) ? quote(text) : text;
	}

	private static boolean needsQuotes(String text) {
		if (text.isEmpty()) {
			return true;
		}
		for (int i = 0; i < text.length(); i++) {
			char c = text.charAt(i);
			if (Character.isWhitespace(c) || c == '"' || c == '=' || Character.isISOControl(c)) {
				return true;
			}
		}
		return false;
	}

	private static String quote(String text) {
		StringBuilder quoted = new StringBuilder(text.length() + 8).append('"');
		for (int i = 0; i < text.length(); i++) {
			char c = text.charAt(i);
			switch (c) {
				case '"' -> quoted.append("\\\"");
				case '\\' -> quoted.append("\\\\");
				case '\n' -> quoted.append("\\n");
				case '\r' -> quoted.append("\\r");
				case '\t' -> quoted.append("\\t");
				default -> {
					if (Character.isISOControl(c)) {
						quoted.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
					}
					else {
						quoted.append(c);
					}
				}
			}
		}
		return quoted.append('"').toString();
	}

	/**
	 * Formats a duration: {@code 0.042ms} and {@code 512.300ms} below one second,
	 * {@code 3.250s}, {@code 2m5.000s} and {@code 1h0m12.004s} above.
	 * @param nanos the duration in nanoseconds, negative when unknown
	 * @return the formatted duration, {@code n/a} when unknown
	 */
	static String formatDuration(long nanos) {
		if (nanos < 0) {
			return "n/a";
		}
		// round once, then pick the unit, so that 999.9996ms is shown as 1.000s
		long micros = (nanos + 500) / 1_000;
		if (micros < 1_000_000L) {
			return String.format(Locale.ROOT, "%.3fms", micros / 1_000.0);
		}
		Duration duration = Duration.ofNanos(nanos + 500_000).truncatedTo(ChronoUnit.MILLIS);
		StringBuilder formatted = new StringBuilder();
		long hours = duration.toHours();
		int minutes = duration.toMinutesPart();
		if (hours > 0) {
			formatted.append(hours).append('h');
		}
		if (hours > 0 || minutes > 0) {
			formatted.append(minutes).append('m');
		}
		return formatted.append(duration.toSecondsPart())
			.append('.')
			.append(String.format(Locale.ROOT, "%03d", duration.toMillisPart()))
			.append('s')
			.toString();
	}

	/**
	 * Describes a failure on one line: the exception, its root cause when different, and
	 * how many other failures were recorded.
	 * @param failure the first failure
	 * @param failureCount the total number of failures
	 * @return the description
	 */
	static String describeFailure(Throwable failure, int failureCount) {
		StringBuilder description = new StringBuilder(failure.toString());
		Throwable rootCause = rootCause(failure);
		if (rootCause != failure) {
			description.append("; root cause: ").append(rootCause);
		}
		if (failureCount > 1) {
			description.append(" (+").append(failureCount - 1).append(" more)");
		}
		return description.toString();
	}

	private static Throwable rootCause(Throwable failure) {
		Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
		Throwable current = failure;
		while (current.getCause() != null && seen.add(current)) {
			current = current.getCause();
		}
		return current;
	}

}
