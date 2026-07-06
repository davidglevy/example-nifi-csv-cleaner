package dgl.nifi;

import java.nio.charset.StandardCharsets;

import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Exercises {@link CsvCleanerProcessor} through NiFi's in-process
 * {@link TestRunner} framework, which stands up the processor exactly as the
 * NiFi runtime would (property validation, scheduling, relationships and
 * provenance) without needing a full NiFi installation.
 */
public class CsvCleanerProcessorTest {

    private TestRunner runner;

    @BeforeEach
    public void setup() {
        runner = TestRunners.newTestRunner(new CsvCleanerProcessor());
    }

    @Test
    public void testCleansWithDefaultSeperators() {
        String input = "field1~^~field2~^~field3-|\nfield1~^~field2~^~field3-|\n";
        String expected = "\"field1\",\"field2\",\"field3\"\n\"field1\",\"field2\",\"field3\"\n";

        runner.enqueue(input.getBytes(StandardCharsets.UTF_8));
        runner.run();

        runner.assertAllFlowFilesTransferred(CsvCleanerProcessor.SUCCESS_RELATIONSHIP, 1);
        MockFlowFile out = runner.getFlowFilesForRelationship(CsvCleanerProcessor.SUCCESS_RELATIONSHIP).get(0);
        out.assertContentEquals(expected);
    }

    @Test
    public void testCleansWithCustomSeperators() {
        runner.setProperty(CsvCleanerProcessor.FIELD_SEPERATOR_PROP, "|");
        runner.setProperty(CsvCleanerProcessor.LINE_SEPERATOR_PROP, "##");

        String input = "a|b|c##\nd|e|f##\n";
        String expected = "\"a\",\"b\",\"c\"\n\"d\",\"e\",\"f\"\n";

        runner.enqueue(input.getBytes(StandardCharsets.UTF_8));
        runner.run();

        runner.assertAllFlowFilesTransferred(CsvCleanerProcessor.SUCCESS_RELATIONSHIP, 1);
        runner.getFlowFilesForRelationship(CsvCleanerProcessor.SUCCESS_RELATIONSHIP)
                .get(0).assertContentEquals(expected);
    }

    @Test
    public void testEmptySeperatorFailsValidation() {
        runner.setProperty(CsvCleanerProcessor.FIELD_SEPERATOR_PROP, "");
        runner.assertNotValid();
    }
}
