# CSV Data Pipeline Engine

A Java data pipeline that reads CSV files, validates and transforms each record through a **chain of processor stages**, and writes cleaned output. Implements the Pipeline (Chain of Responsibility) design pattern with full JUnit test coverage for each stage.

## Tech Stack

| Component | Technology |
|-----------|-----------|
| Language | Java 21 |
| Design Pattern | Pipeline / Chain of Responsibility |
| Data Structures | Queue (record buffer), ArrayList (batch), LinkedHashMap (field order) |
| Testing | JUnit 5 (17 test cases covering each processor + full pipeline) |
| Build | Maven |

## How it works

```
CSV File → [Queue Buffer] → Stage 1: Trim → Stage 2: Required Fields
         → Stage 3: Email → Stage 4: Name Normalise → Stage 5: Range Check
         → Clean Output CSV + Rejection Report
```

Each record flows through the processor chain. A record that fails any stage is immediately rejected and routed to the error report — it does not continue through subsequent stages (short-circuit).

## Project Structure

```
src/main/java/com/anupal/pipeline/
├── Main.java                        # Entry point
├── core/
│   ├── PipelineProcessor.java       # Interface (implement to add stages)
│   └── DataPipeline.java            # Orchestrator — Queue + processor chain
├── model/
│   └── DataRecord.java              # One CSV row flowing through the pipeline
├── processor/
│   └── Processors.java              # 5 processor implementations + factory
├── util/
│   ├── CsvReader.java               # Reads CSV → List<DataRecord>
│   └── CsvWriter.java               # Writes List<DataRecord> → CSV
└── report/
    └── PipelineReport.java          # Prints run summary to console
samples/
├── employees_raw.csv                # Input with dirty/invalid records
└── employees_clean.csv              # Output after pipeline run
```

## Pipeline Stages

| Stage | Processor | What it does |
|-------|-----------|-------------|
| 1 | `WHITESPACE_TRIM` | Trims spaces from all field values |
| 2 | `REQUIRED_FIELD_VALIDATOR` | Rejects records with empty required fields |
| 3 | `EMAIL_FORMAT_VALIDATOR` | Validates email has @ and dot |
| 4 | `NAME_NORMALISER` | Converts names to Title Case |
| 5 | `NUMERIC_RANGE_VALIDATOR` | Validates age is between 18 and 65 |

## Build & Run

```bash
git clone https://github.com/Anupal1008/csv-pipeline-engine.git
cd csv-pipeline-engine

# Build
mvn clean package

# Run on sample data
java -jar target/csv-pipeline-engine.jar samples/employees_raw.csv samples/employees_clean.csv
```

## Sample Output

```
[1] Reading source: samples/employees_raw.csv
    Loaded 10 records.

[2] Building pipeline...
    Stages: [WHITESPACE_TRIM, REQUIRED_FIELD_VALIDATOR, EMAIL_FORMAT_VALIDATOR, NAME_NORMALISER, NUMERIC_RANGE_VALIDATOR[age]]

[3] Running pipeline...
[4] Writing output: samples/employees_clean.csv
    Wrote 6 clean records.

══════════════════════════════════════════════
  PIPELINE RUN REPORT
══════════════════════════════════════════════
  Total input       : 10
  Processed (valid) : 6
  Rejected (invalid): 4
  Success rate      : 60.0%

── Rejection details ──────────────────────
  Row 3: [Required field 'name' is empty at row 3]
  Row 4: [Invalid email format: 'not-an-email' at row 4]
  Row 5: [Field 'age' value 17.0 out of range [18.0, 65.0] at row 5]
  Row 7: [Field 'age' value 200.0 out of range [18.0, 65.0] at row 7]
```

## Running Tests

```bash
mvn test
```

17 JUnit test cases covering each processor individually and full pipeline integration.

## Adding a New Stage

```java
// 1. Implement PipelineProcessor
public class PhoneValidator implements PipelineProcessor {
    @Override
    public void process(DataRecord record) {
        String phone = record.get("phone");
        if (!phone.matches("\\d{10}")) {
            record.markInvalid("Invalid phone at row " + record.getRowNumber());
        }
    }
    @Override public String getName() { return "PHONE_VALIDATOR"; }
}

// 2. Add to pipeline
pipeline.addProcessor(new PhoneValidator());
// Done — no other changes needed.
```

## License

Open source — MIT License.
