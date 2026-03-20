package com.anupal.pipeline.core;

import com.anupal.pipeline.model.DataRecord;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;

/**
 * The DataPipeline orchestrates a chain of PipelineProcessors.
 *
 * Records are buffered in a Queue (FIFO), then each record passes
 * through every processor in order — just like a real data pipeline.
 *
 * Data structures used:
 *  - Queue<DataRecord>  : FIFO buffer for incoming records
 *  - List<PipelineProcessor> : ordered chain of processors
 *  - List<DataRecord>   : output of valid processed records
 *  - List<DataRecord>   : rejected records with error details
 */
public class DataPipeline {

    private final List<PipelineProcessor> processors = new ArrayList<>();

    // Results after run()
    private final List<DataRecord> processed = new ArrayList<>();
    private final List<DataRecord> rejected  = new ArrayList<>();

    /**
     * Add a processor stage to the pipeline.
     * Processors execute in the order they are added.
     */
    public DataPipeline addProcessor(PipelineProcessor processor) {
        processors.add(processor);
        return this;   // fluent API: pipeline.addProcessor(A).addProcessor(B)
    }

    /**
     * Run all records through the full processor chain.
     *
     * Each record is dequeued, passed through every processor in order,
     * then routed to either the processed or rejected list.
     *
     * @param records raw records read from the CSV source
     */
    public void run(List<DataRecord> records) {
        processed.clear();
        rejected.clear();

        // Load all records into a FIFO queue (mimics a streaming data buffer)
        Queue<DataRecord> buffer = new ArrayDeque<>(records);

        while (!buffer.isEmpty()) {
            DataRecord record = buffer.poll();   // take next record from queue

            // Pass through every processor in the chain
            for (PipelineProcessor processor : processors) {
                processor.process(record);
                // Short-circuit: stop processing a record once it is invalid
                if (!record.isValid()) break;
            }

            // Route to output
            if (record.isValid()) {
                processed.add(record);
            } else {
                rejected.add(record);
            }
        }
    }

    // ── Results ───────────────────────────────────────────────────────────────

    /** Records that passed all processors */
    public List<DataRecord> getProcessed() { return processed; }

    /** Records that failed validation at any stage */
    public List<DataRecord> getRejected()  { return rejected; }

    /** Number of processors registered in this pipeline */
    public int getProcessorCount()         { return processors.size(); }

    /** Names of all registered processors, in order */
    public List<String> getProcessorNames() {
        return processors.stream().map(PipelineProcessor::getName).toList();
    }
}
