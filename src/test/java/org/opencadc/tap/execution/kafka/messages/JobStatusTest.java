package org.opencadc.tap.execution.kafka.messages;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

import org.json.JSONObject;
import org.junit.Test;

public class JobStatusTest {

    private static final String COMPLETED = "{"
            + "\"jobID\": \"uws123\","
            + "\"executionID\": \"1\","
            + "\"timestamp\": 1764763200000,"
            + "\"status\": \"COMPLETED\","
            + "\"queryInfo\": {"
            + "  \"startTime\": 1764763190000,"
            + "  \"endTime\": 1764763200000,"
            + "  \"progress\": {\"totalChunks\": 10, \"completedChunks\": 10}"
            + "},"
            + "\"resultInfo\": {"
            + "  \"totalRows\": 2,"
            + "  \"resultLocation\": \"https://gcs.example.com/upload\","
            + "  \"format\": {\"type\": \"VOTable\", \"serialization\": \"BINARY2\"}"
            + "},"
            + "%s"
            + "\"metadata\": {\"query\": \"SELECT TOP 10 * FROM table\", \"database\": \"dp1\"}"
            + "}";

    @Test
    public void testTimings() {
        String json = String.format(COMPLETED,
                "\"timings\": {\"queryExecutionMs\": 6000, \"resultPreparationMs\": 2000},");
        JobStatus status = JobStatus.fromJson(json);

        JobStatus.Timings timings = status.getTimings();
        assertNotNull(timings);
        assertEquals(Long.valueOf(6000), timings.getQueryExecutionMs());
        assertEquals(Long.valueOf(2000), timings.getResultPreparationMs());

        JSONObject out = status.toJson().getJSONObject("timings");
        assertEquals(6000L, out.getLong("queryExecutionMs"));
        assertEquals(2000L, out.getLong("resultPreparationMs"));
    }

    @Test
    public void testNoTimings() {
        JobStatus status = JobStatus.fromJson(String.format(COMPLETED, ""));
        assertNull(status.getTimings());
        assertFalse(status.toJson().has("timings"));

        status = JobStatus.fromJson(String.format(COMPLETED, "\"timings\": null,"));
        assertNull(status.getTimings());
    }

    @Test
    public void testPartialTimings() {
        JobStatus status = JobStatus.fromJson(
                String.format(COMPLETED, "\"timings\": {\"queryExecutionMs\": 6000},"));
        assertNotNull(status.getTimings());
        assertEquals(Long.valueOf(6000), status.getTimings().getQueryExecutionMs());
        assertNull(status.getTimings().getResultPreparationMs());
    }

    @Test
    public void testResultSize() {
        String json = String.format(COMPLETED, "")
                .replace("\"totalRows\": 2,", "\"totalRows\": 2, \"totalBytes\": 52428800,");
        JobStatus status = JobStatus.fromJson(json);
        assertEquals(Long.valueOf(52428800), status.getResultInfo().getTotalBytes());
        assertEquals(52428800L, status.toJson().getJSONObject("resultInfo").getLong("totalBytes"));

        status = JobStatus.fromJson(String.format(COMPLETED, ""));
        assertEquals(Integer.valueOf(2), status.getResultInfo().getTotalRows());
        assertNull(status.getResultInfo().getTotalBytes());
        assertFalse(status.toJson().getJSONObject("resultInfo").has("totalBytes"));
    }
}
