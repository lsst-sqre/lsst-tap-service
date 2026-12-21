package org.opencadc.tap.execution.kafka.services;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import ca.nrc.cadc.uws.Job;
import ca.nrc.cadc.uws.JobInfo;
import ca.nrc.cadc.uws.JobWriter;
import ca.nrc.cadc.xml.XmlUtil;
import java.util.List;
import java.util.stream.Collectors;
import org.jdom2.Element;
import org.junit.Test;
import org.opencadc.tap.execution.kafka.messages.JobStatus;
import org.opencadc.tap.execution.kafka.messages.JobStatus.ExecutionStatus;
import org.opencadc.tap.execution.kafka.messages.JobStatus.QueryInfo;
import org.opencadc.tap.execution.kafka.messages.JobStatus.QueryInfo.Progress;
import org.opencadc.tap.execution.kafka.messages.JobStatus.ResultInfo;
import org.opencadc.tap.execution.kafka.messages.JobStatus.Timings;

public class JobInfoBuilderTest {

    private static JobStatus status(ExecutionStatus phase, Progress progress) {
        JobStatus status = new JobStatus("job123", phase, 0L);
        if (progress != null) {
            QueryInfo queryInfo = new QueryInfo();
            queryInfo.setStartTime(0L);
            queryInfo.setProgress(progress);
            status.setQueryInfo(queryInfo);
        }
        return status;
    }

    private static Progress chunks(int completed, int total) {
        Progress progress = new Progress();
        progress.setCompletedChunks(completed);
        progress.setTotalChunks(total);
        return progress;
    }

    private static Progress bytes(Long processed, Long billed, Boolean cached) {
        Progress progress = new Progress();
        progress.setBytesProcessed(processed);
        progress.setBytesBilled(billed);
        progress.setCached(cached);
        return progress;
    }

    private static JobStatus status(ExecutionStatus phase, Progress progress, Timings timings) {
        JobStatus status = status(phase, progress);
        status.setTimings(timings);
        return status;
    }

    private static ResultInfo result(Integer rows, Long bytes) {
        ResultInfo resultInfo = new ResultInfo();
        resultInfo.setTotalRows(rows);
        resultInfo.setTotalBytes(bytes);
        return resultInfo;
    }

    private static List<String> childNames(Element element) {
        return element.getChildren().stream()
                .map(Element::getName)
                .collect(Collectors.toList());
    }

    private static Element parse(String xml) throws Exception {
        return XmlUtil.buildDocument(xml).getRootElement();
    }

    @Test
    public void testNothingToReport() {
        assertNull(JobInfoBuilder.build(null));
        assertNull(JobInfoBuilder.build(status(ExecutionStatus.EXECUTING, null)));
        assertNull(JobInfoBuilder.build(status(ExecutionStatus.COMPLETED, null)));
        assertNull(JobInfoBuilder.build(status(ExecutionStatus.EXECUTING, new Progress())));
        assertNull(JobInfoBuilder.build(status(ExecutionStatus.EXECUTING, chunks(0, 0))));
        assertNull(JobInfoBuilder.build(status(ExecutionStatus.EXECUTING, bytes(0L, null, false))));

        // The summary is only written once the job has finished.
        JobStatus status = status(ExecutionStatus.EXECUTING, null, new Timings(1000L, 2000L));
        status.setResultInfo(result(0, 1024L));
        assertNull(JobInfoBuilder.build(status));
    }

    @Test
    public void testQservExecuting() throws Exception {
        JobInfo jobInfo = JobInfoBuilder.build(status(ExecutionStatus.EXECUTING, chunks(105, 420)));
        assertNotNull(jobInfo);
        assertEquals("text/xml", jobInfo.getContentType());
        assertEquals(Boolean.TRUE, jobInfo.getValid());
        assertEquals(1, jobInfo.getContent().size());

        Element progress = parse(jobInfo.getContent().get(0));
        assertEquals("progress", progress.getName());
        assertEquals("25", progress.getChildText("percentComplete"));
        assertEquals("105", progress.getChildText("itemsProcessed"));
        assertEquals("420", progress.getChildText("totalItems"));
        assertNull(progress.getChild("message"));
        assertNull(progress.getChild("bytesProcessed"));
    }

    @Test
    public void testQservCompletedHasNoSummary() throws Exception {
        JobInfo jobInfo = JobInfoBuilder.build(status(ExecutionStatus.COMPLETED, chunks(420, 420)));
        assertNotNull(jobInfo);
        assertEquals(1, jobInfo.getContent().size());
        assertEquals("progress", parse(jobInfo.getContent().get(0)).getName());
    }

    @Test
    public void testFullSummary() throws Exception {
        JobStatus status = status(ExecutionStatus.COMPLETED, chunks(420, 420), new Timings(6000L, 2000L));
        status.setResultInfo(result(1000, 52428800L));

        JobInfo jobInfo = JobInfoBuilder.build(status);
        assertNotNull(jobInfo);
        assertEquals(2, jobInfo.getContent().size());

        Element progress = parse(jobInfo.getContent().get(0));
        assertEquals("progress", progress.getName());
        assertEquals("100", progress.getChildText("percentComplete"));

        Element summary = parse(jobInfo.getContent().get(1));
        assertEquals("summary", summary.getName());
        assertEquals(List.of("queryExecutionSeconds", "resultPreparationSeconds",
                "rowCount", "resultSizeBytes"), childNames(summary));
        assertEquals("6.00", summary.getChildText("queryExecutionSeconds"));
        assertEquals("2.00", summary.getChildText("resultPreparationSeconds"));
        assertEquals("1000", summary.getChildText("rowCount"));
        assertEquals("52428800", summary.getChildText("resultSizeBytes"));
    }

    @Test
    public void testBigQueryFullSummary() throws Exception {
        JobStatus status = status(ExecutionStatus.COMPLETED,
                bytes(1073741824L, 1073741824L, true), new Timings(12000L, 500L));
        status.setResultInfo(result(1000, 52428800L));

        JobInfo jobInfo = JobInfoBuilder.build(status);
        assertNotNull(jobInfo);
        assertEquals(1, jobInfo.getContent().size());

        Element summary = parse(jobInfo.getContent().get(0));
        assertEquals("summary", summary.getName());
        assertEquals(List.of("queryExecutionSeconds", "resultPreparationSeconds", "rowCount",
                "resultSizeBytes", "bytesProcessed", "cached"), childNames(summary));
        assertEquals("12.00", summary.getChildText("queryExecutionSeconds"));
        assertEquals("0.50", summary.getChildText("resultPreparationSeconds"));
        assertEquals("1073741824", summary.getChildText("bytesProcessed"));
        assertEquals("true", summary.getChildText("cached"));
    }

    @Test
    public void testBigQueryErrorKeepsSummary() throws Exception {
        JobInfo jobInfo = JobInfoBuilder.build(status(ExecutionStatus.ERROR, bytes(2048L, null, false)));
        assertNotNull(jobInfo);
        assertEquals(1, jobInfo.getContent().size());

        Element summary = parse(jobInfo.getContent().get(0));
        assertEquals(List.of("bytesProcessed", "cached"), childNames(summary));
        assertEquals("2048", summary.getChildText("bytesProcessed"));
        assertEquals("false", summary.getChildText("cached"));
    }

    @Test
    public void testMissingValuesLeftOut() throws Exception {
        // Older bridge: no result size, no result preparation time.
        JobStatus status = status(ExecutionStatus.COMPLETED, chunks(10, 10), new Timings(500L, null));
        status.setResultInfo(result(2, null));
        Element summary = parse(JobInfoBuilder.build(status).getContent().get(1));
        assertEquals(List.of("queryExecutionSeconds", "rowCount"), childNames(summary));

        // No progress at all still gives a summary.
        status = status(ExecutionStatus.COMPLETED, null);
        status.setResultInfo(result(0, 1024L));
        JobInfo jobInfo = JobInfoBuilder.build(status);
        assertEquals(1, jobInfo.getContent().size());
        summary = parse(jobInfo.getContent().get(0));
        assertEquals(List.of("rowCount", "resultSizeBytes"), childNames(summary));
        assertEquals("0", summary.getChildText("rowCount"));
    }

    @Test
    public void testToSeconds() {
        assertEquals("0.00", JobInfoBuilder.toSeconds(0));
        assertEquals("0.00", JobInfoBuilder.toSeconds(4));
        assertEquals("0.01", JobInfoBuilder.toSeconds(5));
        assertEquals("6.65", JobInfoBuilder.toSeconds(6650));
        assertEquals("1.40", JobInfoBuilder.toSeconds(1401));
        assertEquals("3600.00", JobInfoBuilder.toSeconds(3600000));
    }

    @Test
    public void testJobWriterOutput() {
        JobInfo jobInfo = JobInfoBuilder.build(
                status(ExecutionStatus.COMPLETED, chunks(420, 420), new Timings(6000L, 2000L)));
        assertNotNull(jobInfo);
        assertEquals(2, jobInfo.getContent().size());

        Job job = mock(Job.class);
        when(job.getJobInfo()).thenReturn(jobInfo);

        Element element = new JobWriter().getJobInfo(job);
        assertNotNull(element);
        assertEquals("jobInfo", element.getName());
        assertEquals(List.of("progress", "summary"), childNames(element));
    }
}
