package com.anupal.pipeline.core;

import com.anupal.pipeline.model.DataRecord;

/**
 * Core interface for the Pipeline (Chain of Responsibility) design pattern.
 *
 * Each processor in the pipeline receives a DataRecord, does one job
 * (validate, trim, normalise, enrich, filter), then passes it along.
 *
 * Design pattern: Chain of Responsibility / Pipeline
 *
 * Adding a new transformation step = implement this interface + register
 * in PipelineBuilder. Nothing else changes. This is the Open/Closed principle.
 */
public interface PipelineProcessor {

    /**
     * Process a single data record.
     *
     * The processor may:
     *  - Validate a field and call record.markInvalid("reason")
     *  - Transform a field and call record.set("field", newValue) + record.markTransformed()
     *  - Leave the record unchanged if it doesn't apply
     *
     * @param record the record flowing through the pipeline
     */
    void process(DataRecord record);

    /** Human-readable name shown in pipeline run reports */
    String getName();
}
