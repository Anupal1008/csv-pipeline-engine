package com.anupal.pipeline.util;

import com.anupal.pipeline.model.DataRecord;

import java.io.*;
import java.util.List;

/**
 * Writes a list of DataRecord objects to a CSV file.
 * Header row is derived from the first record's field names.
 */
public class CsvWriter {

    /**
     * Write records to a CSV file.
     *
     * @param records   records to write
     * @param filePath  output file path
     * @throws IOException if the file cannot be written
     */
    public void write(List<DataRecord> records, String filePath) throws IOException {
        if (records.isEmpty()) {
            System.out.println("  [CsvWriter] No records to write.");
            return;
        }

        try (BufferedWriter writer = new BufferedWriter(new FileWriter(filePath))) {
            // Write header from first record's field names
            String header = String.join(",", records.get(0).getFields().keySet());
            writer.write(header);
            writer.newLine();

            // Write each record
            for (DataRecord record : records) {
                String row = record.getFields().values().stream()
                    .map(this::escapeCsv)
                    .reduce((a, b) -> a + "," + b)
                    .orElse("");
                writer.write(row);
                writer.newLine();
            }
        }
    }

    /** Wrap in quotes if the value contains a comma, quote, or newline */
    private String escapeCsv(String value) {
        if (value == null) return "";
        if (value.contains(",") || value.contains("\"") || value.contains("\n")) {
            return "\"" + value.replace("\"", "\"\"") + "\"";
        }
        return value;
    }
}
