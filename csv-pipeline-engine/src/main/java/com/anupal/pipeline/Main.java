package com.anupal.pipeline;

import com.anupal.pipeline.core.DataPipeline;
import com.anupal.pipeline.model.DataRecord;
import com.anupal.pipeline.processor.Processors;
import com.anupal.pipeline.report.PipelineReport;
import com.anupal.pipeline.util.CsvReader;
import com.anupal.pipeline.util.CsvWriter;

import java.util.List;

/**
 * CSV Data Pipeline Engine — entry point.
 *
 * Usage:
 *   java -jar csv-pipeline-engine.jar <input.csv> <output.csv>
 *
 * Example:
 *   java -jar csv-pipeline-engine.jar samples/employees_raw.csv samples/employees_clean.csv
 */
public class Main {

    public static void main(String[] args) throws Exception {
        System.out.println("══════════════════════════════════════════════");
        System.out.println("  CSV Data Pipeline Engine  v1.0.0");
        System.out.println("  github.com/Anupal1008/csv-pipeline-engine");
        System.out.println("══════════════════════════════════════════════\n");

        String inputFile  = args.length > 0 ? args[0] : "samples/employees_raw.csv";
        String outputFile = args.length > 1 ? args[1] : "samples/employees_clean.csv";

        // ── Step 1: Read source CSV ────────────────────────────────────────────
        System.out.println("[1] Reading source: " + inputFile);
        CsvReader reader  = new CsvReader();
        List<DataRecord> records = reader.read(inputFile);
        System.out.println("    Loaded " + records.size() + " records.\n");

        // ── Step 2: Build the pipeline ─────────────────────────────────────────
        // Each addProcessor() call registers one stage.
        // Processors run in this exact order for every record.
        System.out.println("[2] Building pipeline...");
        DataPipeline pipeline = new DataPipeline()
            .addProcessor(Processors.whitespace())                    // stage 1: trim all fields
            .addProcessor(Processors.requiredFields("name", "email")) // stage 2: required checks
            .addProcessor(Processors.emailFormat("email"))            // stage 3: email validation
            .addProcessor(Processors.normaliseName("name"))           // stage 4: title-case names
            .addProcessor(Processors.numericRange("age", 18, 65));   // stage 5: age range check
        System.out.println("    Stages: " + pipeline.getProcessorNames() + "\n");

        // ── Step 3: Run the pipeline ───────────────────────────────────────────
        System.out.println("[3] Running pipeline...");
        pipeline.run(records);

        // ── Step 4: Write clean output ─────────────────────────────────────────
        System.out.println("[4] Writing output: " + outputFile);
        CsvWriter writer = new CsvWriter();
        writer.write(pipeline.getProcessed(), outputFile);
        System.out.println("    Wrote " + pipeline.getProcessed().size() + " clean records.\n");

        // ── Step 5: Print report ───────────────────────────────────────────────
        PipelineReport.print(pipeline, records.size());
    }
}
