package com.anupal.pipeline.report;

import com.anupal.pipeline.core.DataPipeline;
import com.anupal.pipeline.model.DataRecord;

import java.util.List;

/**
 * Generates a human-readable summary report of a pipeline run.
 */
public class PipelineReport {

    /**
     * Print a full pipeline run report to stdout.
     *
     * @param pipeline   the pipeline that was run
     * @param totalInput total number of input records
     */
    public static void print(DataPipeline pipeline, int totalInput) {
        List<DataRecord> processed = pipeline.getProcessed();
        List<DataRecord> rejected  = pipeline.getRejected();

        System.out.println("\n══════════════════════════════════════════════");
        System.out.println("  PIPELINE RUN REPORT");
        System.out.println("══════════════════════════════════════════════");
        System.out.println("  Pipeline stages   : " + pipeline.getProcessorNames());
        System.out.println("  Total input       : " + totalInput);
        System.out.println("  Processed (valid) : " + processed.size());
        System.out.println("  Rejected (invalid): " + rejected.size());
        double pct = totalInput > 0 ? (processed.size() * 100.0 / totalInput) : 0;
        System.out.printf("  Success rate      : %.1f%%%n", pct);

        if (!rejected.isEmpty()) {
            System.out.println("\n── Rejection details ──────────────────────");
            for (DataRecord r : rejected) {
                System.out.println("  Row " + r.getRowNumber() + ": " + r.getErrors());
            }
        }

        System.out.println("══════════════════════════════════════════════\n");
    }
}
