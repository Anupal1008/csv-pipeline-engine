package com.anupal.pipeline.util;

import com.anupal.pipeline.model.DataRecord;

import java.io.*;
import java.util.*;

/**
 * Reads a CSV file and returns a list of DataRecord objects.
 * The first line is treated as the header row (field names).
 */
public class CsvReader {

    /**
     * Read all records from a CSV file.
     *
     * @param filePath path to the CSV file
     * @return list of DataRecord, one per data row (header excluded)
     * @throws IOException if the file cannot be read
     */
    public List<DataRecord> read(String filePath) throws IOException {
        List<DataRecord> records = new ArrayList<>();

        try (BufferedReader reader = new BufferedReader(new FileReader(filePath))) {
            String headerLine = reader.readLine();
            if (headerLine == null) return records;

            String[] headers = parseCsvLine(headerLine);
            int rowNumber = 1;
            String line;

            while ((line = reader.readLine()) != null) {
                rowNumber++;
                if (line.isBlank()) continue;

                String[] values = parseCsvLine(line);
                Map<String, String> fields = new LinkedHashMap<>();

                for (int i = 0; i < headers.length; i++) {
                    fields.put(headers[i].trim(), i < values.length ? values[i] : "");
                }

                records.add(new DataRecord(rowNumber, fields));
            }
        }

        return records;
    }

    /** Simple CSV line parser — handles quoted fields with commas inside */
    private String[] parseCsvLine(String line) {
        List<String> tokens = new ArrayList<>();
        boolean inQuotes = false;
        StringBuilder current = new StringBuilder();

        for (char c : line.toCharArray()) {
            if (c == '"') {
                inQuotes = !inQuotes;
            } else if (c == ',' && !inQuotes) {
                tokens.add(current.toString());
                current.setLength(0);
            } else {
                current.append(c);
            }
        }
        tokens.add(current.toString());
        return tokens.toArray(new String[0]);
    }
}
