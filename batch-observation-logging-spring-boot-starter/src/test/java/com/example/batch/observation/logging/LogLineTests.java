package com.example.batch.observation.logging;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class LogLineTests {

	@Test
	void quotesAndEscapesValuesThatWouldBreakTheLine() {
		String line = new LogLine("Batch step ended:").add("step", "plain")
			.add("failure", "java.lang.IllegalStateException: bad \"value\"\nsecond line")
			.add("empty", "")
			.add("missing", null)
			.toString();
		assertThat(line).isEqualTo("Batch step ended: step=plain"
				+ " failure=\"java.lang.IllegalStateException: bad \\\"value\\\"\\nsecond line\" empty=\"\" missing=n/a");
		assertThat(line).doesNotContain("\n");
	}

	@Test
	void truncatesVeryLongValues() {
		String line = new LogLine("m").add("v", "x".repeat(5000)).toString();
		assertThat(line).hasSize("m v=".length() + 1000 + "...".length());
	}

	@Test
	void formatsDurations() {
		assertThat(LogLine.formatDuration(-1)).isEqualTo("n/a");
		assertThat(LogLine.formatDuration(0)).isEqualTo("0.000ms");
		assertThat(LogLine.formatDuration(42_000)).isEqualTo("0.042ms");
		assertThat(LogLine.formatDuration(512_300_000)).isEqualTo("512.300ms");
		assertThat(LogLine.formatDuration(999_999_600)).isEqualTo("1.000s");
		assertThat(LogLine.formatDuration(1_999_999_999)).isEqualTo("2.000s");
		assertThat(LogLine.formatDuration(3_250_000_000L)).isEqualTo("3.250s");
		assertThat(LogLine.formatDuration(125_000_000_000L)).isEqualTo("2m5.000s");
		assertThat(LogLine.formatDuration(3_612_004_000_000L)).isEqualTo("1h0m12.004s");
	}

	@Test
	void describesFailuresWithTheirRootCause() {
		Exception root = new IllegalArgumentException("root");
		Exception failure = new RuntimeException("wrapper", new IllegalStateException("middle", root));
		assertThat(LogLine.describeFailure(failure, 3)).isEqualTo(
				"java.lang.RuntimeException: wrapper; root cause: java.lang.IllegalArgumentException: root (+2 more)");
		assertThat(LogLine.describeFailure(root, 1)).isEqualTo("java.lang.IllegalArgumentException: root");
	}

}
