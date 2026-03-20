package com.anupal.pipeline.processor;

import com.anupal.pipeline.core.PipelineProcessor;
import com.anupal.pipeline.model.DataRecord;

import java.util.Set;

// ═══════════════════════════════════════════════════════════════════════════
//  All 5 processors live in one file for simplicity.
//  Each one does exactly one job — Single Responsibility Principle.
// ═══════════════════════════════════════════════════════════════════════════

/**
 * Processor 1: Trims whitespace from every field value.
 * Runs first so downstream processors get clean data.
 */
class WhitespaceTrimProcessor implements PipelineProcessor {

    @Override
    public void process(DataRecord record) {
        record.getFields().forEach((key, value) -> {
            if (value != null) {
                record.set(key, value.trim());
            }
        });
        record.markTransformed();
    }

    @Override public String getName() { return "WHITESPACE_TRIM"; }
}

/**
 * Processor 2: Validates that required fields are not empty.
 * Marks the record INVALID if any required field is blank.
 */
class RequiredFieldValidator implements PipelineProcessor {

    private final Set<String> requiredFields;

    public RequiredFieldValidator(String... fields) {
        this.requiredFields = Set.of(fields);
    }

    @Override
    public void process(DataRecord record) {
        for (String field : requiredFields) {
            String value = record.get(field);
            if (value == null || value.isBlank()) {
                record.markInvalid("Required field '" + field + "' is empty at row " + record.getRowNumber());
            }
        }
    }

    @Override public String getName() { return "REQUIRED_FIELD_VALIDATOR"; }
}

/**
 * Processor 3: Validates email format using a simple pattern check.
 * Does not use complex regex — checks for @ and at least one dot after it.
 */
class EmailFormatValidator implements PipelineProcessor {

    private final String emailField;

    public EmailFormatValidator(String emailField) {
        this.emailField = emailField;
    }

    @Override
    public void process(DataRecord record) {
        String email = record.get(emailField);
        if (email.isBlank()) return;   // let RequiredFieldValidator handle blanks

        boolean valid = email.contains("@") &&
                        email.indexOf("@") > 0 &&
                        email.indexOf(".") > email.indexOf("@") + 1 &&
                        !email.endsWith(".");

        if (!valid) {
            record.markInvalid("Invalid email format: '" + email + "' at row " + record.getRowNumber());
        }
    }

    @Override public String getName() { return "EMAIL_FORMAT_VALIDATOR"; }
}

/**
 * Processor 4: Normalises a name field to Title Case.
 * e.g. "john DOE" → "John Doe"
 */
class NameNormaliserProcessor implements PipelineProcessor {

    private final String nameField;

    public NameNormaliserProcessor(String nameField) {
        this.nameField = nameField;
    }

    @Override
    public void process(DataRecord record) {
        String name = record.get(nameField);
        if (name.isBlank()) return;

        // Split by spaces, capitalise first letter of each word
        String[] words = name.toLowerCase().split("\\s+");
        StringBuilder result = new StringBuilder();
        for (String word : words) {
            if (!word.isEmpty()) {
                result.append(Character.toUpperCase(word.charAt(0)))
                      .append(word.substring(1))
                      .append(" ");
            }
        }

        record.set(nameField, result.toString().trim());
        record.markTransformed();
    }

    @Override public String getName() { return "NAME_NORMALISER"; }
}

/**
 * Processor 5: Validates that a numeric field contains a valid positive number.
 * e.g. validates "age", "salary", "quantity" fields.
 */
class NumericRangeValidator implements PipelineProcessor {

    private final String field;
    private final double min;
    private final double max;

    public NumericRangeValidator(String field, double min, double max) {
        this.field = field;
        this.min   = min;
        this.max   = max;
    }

    @Override
    public void process(DataRecord record) {
        String raw = record.get(field);
        if (raw.isBlank()) return;

        try {
            double value = Double.parseDouble(raw);
            if (value < min || value > max) {
                record.markInvalid(
                    "Field '" + field + "' value " + value +
                    " out of range [" + min + ", " + max + "] at row " + record.getRowNumber()
                );
            }
        } catch (NumberFormatException e) {
            record.markInvalid(
                "Field '" + field + "' is not a valid number: '" + raw + "' at row " + record.getRowNumber()
            );
        }
    }

    @Override public String getName() { return "NUMERIC_RANGE_VALIDATOR[" + field + "]"; }
}

// ═══════════════════════════════════════════════════════════════════════════
//  Public factory class — exposes all processors via static methods.
//  Callers import Processors.whitespace(), Processors.requiredFields(...), etc.
// ═══════════════════════════════════════════════════════════════════════════
public class Processors {

    private Processors() {}

    public static PipelineProcessor whitespace() {
        return new WhitespaceTrimProcessor();
    }

    public static PipelineProcessor requiredFields(String... fields) {
        return new RequiredFieldValidator(fields);
    }

    public static PipelineProcessor emailFormat(String field) {
        return new EmailFormatValidator(field);
    }

    public static PipelineProcessor normaliseName(String field) {
        return new NameNormaliserProcessor(field);
    }

    public static PipelineProcessor numericRange(String field, double min, double max) {
        return new NumericRangeValidator(field, min, max);
    }
}
