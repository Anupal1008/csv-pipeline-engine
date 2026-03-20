package com.anupal.pipeline;

import com.anupal.pipeline.core.DataPipeline;
import com.anupal.pipeline.model.DataRecord;
import com.anupal.pipeline.processor.Processors;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * JUnit 5 test suite for the CSV Data Pipeline Engine.
 *
 * Tests cover each processor individually AND the full pipeline
 * end-to-end — matching the IBM JD requirement:
 *   "Writing JUnit testcases for the pipelines"
 */
class DataPipelineTest {

    // ── Helper: build a record from key-value pairs ───────────────────────────
    private DataRecord rec(int row, String... kv) {
        Map<String, String> fields = new java.util.LinkedHashMap<>();
        for (int i = 0; i < kv.length - 1; i += 2) {
            fields.put(kv[i], kv[i + 1]);
        }
        return new DataRecord(row, fields);
    }

    // ── Whitespace trim processor ─────────────────────────────────────────────

    @Test
    void whitespace_shouldTrimAllFields() {
        DataRecord r = rec(1, "name", "  John Doe  ", "email", " john@test.com ");
        Processors.whitespace().process(r);
        assertEquals("John Doe", r.get("name"));
        assertEquals("john@test.com", r.get("email"));
    }

    // ── Required field validator ──────────────────────────────────────────────

    @Test
    void requiredField_presentField_shouldRemainValid() {
        DataRecord r = rec(1, "name", "John", "email", "j@t.com");
        Processors.requiredFields("name", "email").process(r);
        assertTrue(r.isValid());
    }

    @Test
    void requiredField_missingField_shouldMarkInvalid() {
        DataRecord r = rec(2, "name", "", "email", "j@t.com");
        Processors.requiredFields("name", "email").process(r);
        assertFalse(r.isValid());
        assertTrue(r.getErrors().get(0).contains("name"));
    }

    @Test
    void requiredField_blankWhitespace_shouldMarkInvalid() {
        DataRecord r = rec(3, "name", "   ", "email", "j@t.com");
        // Run whitespace trim first (as in real pipeline), then required check
        Processors.whitespace().process(r);
        Processors.requiredFields("name").process(r);
        assertFalse(r.isValid());
    }

    // ── Email format validator ────────────────────────────────────────────────

    @Test
    void email_validFormat_shouldRemainValid() {
        DataRecord r = rec(1, "email", "anupal@deloitte.com");
        Processors.emailFormat("email").process(r);
        assertTrue(r.isValid());
    }

    @Test
    void email_missingAt_shouldMarkInvalid() {
        DataRecord r = rec(2, "email", "notanemail.com");
        Processors.emailFormat("email").process(r);
        assertFalse(r.isValid());
    }

    @Test
    void email_missingDotAfterAt_shouldMarkInvalid() {
        DataRecord r = rec(3, "email", "user@nodot");
        Processors.emailFormat("email").process(r);
        assertFalse(r.isValid());
    }

    @Test
    void email_blankField_shouldNotValidate() {
        // Blank email is handled by RequiredFieldValidator, not EmailFormatValidator
        DataRecord r = rec(4, "email", "");
        Processors.emailFormat("email").process(r);
        assertTrue(r.isValid());   // email validator skips blank — stays valid
    }

    // ── Name normaliser ───────────────────────────────────────────────────────

    @Test
    void name_allLowercase_shouldBeTitleCased() {
        DataRecord r = rec(1, "name", "john doe");
        Processors.normaliseName("name").process(r);
        assertEquals("John Doe", r.get("name"));
    }

    @Test
    void name_allUppercase_shouldBeTitleCased() {
        DataRecord r = rec(2, "name", "JANE SMITH");
        Processors.normaliseName("name").process(r);
        assertEquals("Jane Smith", r.get("name"));
    }

    @Test
    void name_mixedCase_shouldBeTitleCased() {
        DataRecord r = rec(3, "name", "rAHUL kUMAR");
        Processors.normaliseName("name").process(r);
        assertEquals("Rahul Kumar", r.get("name"));
    }

    // ── Numeric range validator ───────────────────────────────────────────────

    @Test
    void numeric_valueInRange_shouldRemainValid() {
        DataRecord r = rec(1, "age", "30");
        Processors.numericRange("age", 18, 65).process(r);
        assertTrue(r.isValid());
    }

    @Test
    void numeric_valueTooLow_shouldMarkInvalid() {
        DataRecord r = rec(2, "age", "15");
        Processors.numericRange("age", 18, 65).process(r);
        assertFalse(r.isValid());
        assertTrue(r.getErrors().get(0).contains("out of range"));
    }

    @Test
    void numeric_valueTooHigh_shouldMarkInvalid() {
        DataRecord r = rec(3, "age", "100");
        Processors.numericRange("age", 18, 65).process(r);
        assertFalse(r.isValid());
    }

    @Test
    void numeric_nonNumericValue_shouldMarkInvalid() {
        DataRecord r = rec(4, "age", "twenty");
        Processors.numericRange("age", 18, 65).process(r);
        assertFalse(r.isValid());
        assertTrue(r.getErrors().get(0).contains("not a valid number"));
    }

    // ── Full pipeline integration tests ──────────────────────────────────────

    @Test
    void pipeline_cleanRecord_shouldPassAllStages() {
        DataRecord r = rec(1,
            "name", "  john doe  ",
            "email", "john@example.com",
            "age", "28"
        );

        DataPipeline pipeline = new DataPipeline()
            .addProcessor(Processors.whitespace())
            .addProcessor(Processors.requiredFields("name", "email"))
            .addProcessor(Processors.emailFormat("email"))
            .addProcessor(Processors.normaliseName("name"))
            .addProcessor(Processors.numericRange("age", 18, 65));

        pipeline.run(List.of(r));

        assertEquals(1, pipeline.getProcessed().size());
        assertEquals(0, pipeline.getRejected().size());
        assertEquals("John Doe", pipeline.getProcessed().get(0).get("name"));
    }

    @Test
    void pipeline_invalidEmail_shouldBeRejected() {
        DataRecord r = rec(2, "name", "Jane", "email", "notvalid", "age", "25");

        DataPipeline pipeline = new DataPipeline()
            .addProcessor(Processors.whitespace())
            .addProcessor(Processors.requiredFields("name", "email"))
            .addProcessor(Processors.emailFormat("email"))
            .addProcessor(Processors.numericRange("age", 18, 65));

        pipeline.run(List.of(r));

        assertEquals(0, pipeline.getProcessed().size());
        assertEquals(1, pipeline.getRejected().size());
    }

    @Test
    void pipeline_mixedRecords_shouldSeparateCorrectly() {
        DataRecord valid   = rec(1, "name", "Anupal Dhar", "email", "a@d.com", "age", "25");
        DataRecord invalid = rec(2, "name", "", "email", "x@y.com", "age", "30");

        DataPipeline pipeline = new DataPipeline()
            .addProcessor(Processors.whitespace())
            .addProcessor(Processors.requiredFields("name", "email"))
            .addProcessor(Processors.emailFormat("email"))
            .addProcessor(Processors.numericRange("age", 18, 65));

        pipeline.run(List.of(valid, invalid));

        assertEquals(1, pipeline.getProcessed().size());
        assertEquals(1, pipeline.getRejected().size());
    }

    @Test
    void pipeline_shortCircuitsOnFirstInvalidStage() {
        // Record is invalid at stage 2 (missing name). Stage 3+ should not run.
        DataRecord r = rec(1, "name", "", "email", "bad-email", "age", "-5");

        DataPipeline pipeline = new DataPipeline()
            .addProcessor(Processors.whitespace())
            .addProcessor(Processors.requiredFields("name"))   // fails here
            .addProcessor(Processors.emailFormat("email"))     // should NOT run
            .addProcessor(Processors.numericRange("age", 18, 65)); // should NOT run

        pipeline.run(List.of(r));

        // Only 1 error — the short-circuit prevented additional errors being added
        assertEquals(1, pipeline.getRejected().get(0).getErrors().size());
    }
}
