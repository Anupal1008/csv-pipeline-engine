package com.anupal.pipeline.model;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Represents a single record flowing through the data pipeline.
 *
 * Each record holds:
 *  - A row number (for error reporting)
 *  - A map of field name → value (preserves column order)
 *  - A list of validation errors collected by processors
 *  - A status: VALID, INVALID, or TRANSFORMED
 */
public class DataRecord {

    public enum Status { VALID, INVALID, TRANSFORMED }

    private final int rowNumber;
    private final Map<String, String> fields;
    private Status status;
    private final java.util.List<String> errors;

    public DataRecord(int rowNumber, Map<String, String> fields) {
        this.rowNumber = rowNumber;
        this.fields    = new LinkedHashMap<>(fields);   // preserve insertion order
        this.status    = Status.VALID;
        this.errors    = new java.util.ArrayList<>();
    }

    // ── Field access ──────────────────────────────────────────────────────────

    public String get(String field) {
        return fields.getOrDefault(field, "");
    }

    public void set(String field, String value) {
        fields.put(field, value);
    }

    public Map<String, String> getFields() {
        return fields;
    }

    // ── Status & errors ───────────────────────────────────────────────────────

    public void markInvalid(String reason) {
        this.status = Status.INVALID;
        this.errors.add(reason);
    }

    public void markTransformed() {
        if (this.status != Status.INVALID) {
            this.status = Status.TRANSFORMED;
        }
    }

    public boolean isValid()       { return status != Status.INVALID; }
    public Status  getStatus()     { return status; }
    public int     getRowNumber()  { return rowNumber; }
    public java.util.List<String> getErrors() { return errors; }

    @Override
    public String toString() {
        return "DataRecord{row=" + rowNumber + ", status=" + status + ", fields=" + fields + "}";
    }
}
