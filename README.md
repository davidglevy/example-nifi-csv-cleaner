# NiFi CSV Cleaner

A custom [Apache NiFi](https://nifi.apache.org/) processor bundle that normalizes "dirty" delimited text into standard, quoted CSV.

It is built for source data that uses **multi-character** field and line separators (for example `~^~` between fields and `-|` at the end of a record) and that may contain embedded newlines, commas, and quote characters inside field values. The processor rewrites each record into RFC-4180-style CSV where every field is wrapped in double quotes and embedded quotes are escaped.

## What it does

Given an incoming FlowFile, the processor:

1. Splits each record into fields on the configured (potentially multi-character) **field separator**.
2. Detects record boundaries using the configured (potentially multi-character) **line separator**, which allows a single logical record to span multiple physical lines (embedded newlines are preserved inside a field).
3. Emits each record as a comma-separated line where:
   - every field is surrounded by double quotes (`"`),
   - any `"` inside a field is escaped by doubling it (`""`),
   - empty fields are preserved as `""`.
4. Passes blank lines (empty lines that are not in the middle of a record) through as-is.

Routing:
- On success the FlowFile is routed to the **success** relationship.
- If processing throws, the FlowFile is routed to the **failure** relationship.

### Example

Input (fields separated by `~^~`, records terminated by `-|`):

```
field1~^~field2~^~field3-|
field1~^~field2~^~field3-|
```

Output:

```
"field1","field2","field3"
"field1","field2","field3"
```

Embedded quotes, commas, empty fields, and multi-line fields are handled as shown in the test cases in
`nifi-csv.cleaner-processors/src/test/java/dgl/nifi/ReplacerStreamCallbackTest.java`.

## Configuration

The `CsvCleanerProcessor` exposes two required properties:

| Property | Display name | Default | Description |
| --- | --- | --- | --- |
| `FIELD_SEPERATOR` | Field Seperator | `~^~` | The (potentially multi-character) separator between fields within a record. |
| `LINE_SEPERATOR` | Line Seperator | `-\|` | The (potentially multi-character) marker at the end of a complete record. |

Both properties must be non-empty.

## Project structure

This is a standard NiFi NAR bundle built with Maven, using `org.apache.nifi:nifi-nar-bundles` **1.9.2** as the parent.

```
csv-cleaner (pom)
├── nifi-csv.cleaner-processors   # the processor implementation (jar)
│   └── dgl.nifi.CsvCleanerProcessor
│   └── dgl.nifi.ReplacerStreamCallback
└── nifi-csv.cleaner-nar          # packages the processor into a deployable .nar
```

- **`CsvCleanerProcessor`** — the NiFi `AbstractProcessor`. It reads the two properties, wires up the stream callback, and handles success/failure routing and provenance reporting.
- **`ReplacerStreamCallback`** — a `StreamCallback` that implements the actual streaming transform. It uses Guava's `Splitter` to split fields (which reliably retains empty fields) and buffers input until a complete record (terminated by the line separator) is read.
- **`nifi-csv.cleaner-nar`** — assembles the processor and its dependencies into a `.nar` archive that can be dropped into a NiFi installation.

The processor is registered as a NiFi service provider in:
`nifi-csv.cleaner-processors/src/main/resources/META-INF/services/org.apache.nifi.processor.Processor`.

## Building

Requires a JDK and Maven.

```bash
mvn clean install
```

This runs the unit tests and produces the deployable archive at:

```
nifi-csv.cleaner-nar/target/nifi-csv.cleaner-nar-0.1.nar
```

## Deploying to NiFi

1. Build the `.nar` as above.
2. Copy the resulting `nifi-csv.cleaner-nar-0.1.nar` into the `lib/` (or `extensions/`) directory of your NiFi installation.
3. Restart NiFi.
4. Add the **CsvCleanerProcessor** to your flow, configure the field and line separators, and connect the `success` and `failure` relationships.

> This bundle targets NiFi **1.9.2** (the parent bundle version). Deploy it into a compatible NiFi runtime.

## Testing

Unit tests live in `nifi-csv.cleaner-processors/src/test/java/dgl/nifi/ReplacerStreamCallbackTest.java` and
cover simple records, empty fields, quote/comma escaping, multi-line fields, and blank lines. Run them with:

```bash
mvn test
```

The suite also contains large-file throughput tests (`test5megabytes`, `test50megabytes`, `test500megabytes`)
that are annotated `@Ignore` by default because they write multi-hundred-megabyte files to `/temp`.

## Notes

- The property and class names use the spelling "seperator" (rather than "separator"); the property keys
  (`FIELD_SEPERATOR`, `LINE_SEPERATOR`) reflect this and must be matched exactly when configuring the processor.
- The processor annotations (`@Tags`, `@CapabilityDescription`, etc.) are still the NiFi archetype placeholders.
