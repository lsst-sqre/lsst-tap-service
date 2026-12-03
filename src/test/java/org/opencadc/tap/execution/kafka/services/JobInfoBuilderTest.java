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

    private static Element parse(String xml) throws Exception {
        return XmlUtil.buildDocument(xml).getRootElement();
    }

    @Test
    public void testNoQueryInfo() {
        assertNull(JobInfoBuilder.build(status(ExecutionStatus.EXECUTING, null)));
        assertNull(JobInfoBuilder.build(status(ExecutionStatus.COMPLETED, null)));
        assertNull(JobInfoBuilder.build(null));
    }

    @Test
    public void testEmptyProgress() {
        assertNull(JobInfoBuilder.build(status(ExecutionStatus.EXECUTING, new Progress())));
        assertNull(JobInfoBuilder.build(status(ExecutionStatus.EXECUTING, chunks(0, 0))));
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
    public void testBigQueryExecuting() {
        assertNull(JobInfoBuilder.build(status(ExecutionStatus.EXECUTING, bytes(0L, null, false))));
    }

    @Test
    public void testBigQueryCompleted() throws Exception {
        JobInfo jobInfo = JobInfoBuilder.build(
                status(ExecutionStatus.COMPLETED, bytes(1073741824L, 1073741824L, false)));
        assertNotNull(jobInfo);
        assertEquals(1, jobInfo.getContent().size());

        Element summary = parse(jobInfo.getContent().get(0));
        assertEquals("summary", summary.getName());
        assertEquals("1073741824", summary.getChildText("bytesProcessed"));
        assertEquals("1073741824", summary.getChildText("bytesBilled"));
        assertEquals("false", summary.getChildText("cached"));
    }

    @Test
    public void testBigQueryCached() throws Exception {
        JobInfo jobInfo = JobInfoBuilder.build(status(ExecutionStatus.COMPLETED, bytes(0L, 0L, true)));
        assertNotNull(jobInfo);
        assertEquals(1, jobInfo.getContent().size());

        Element summary = parse(jobInfo.getContent().get(0));
        assertEquals("0", summary.getChildText("bytesBilled"));
        assertEquals("true", summary.getChildText("cached"));
    }

    @Test
    public void testBigQueryErrorKeepsSummaryWithoutBilled() throws Exception {
        JobInfo jobInfo = JobInfoBuilder.build(status(ExecutionStatus.ERROR, bytes(2048L, null, false)));
        assertNotNull(jobInfo);
        assertEquals(1, jobInfo.getContent().size());

        Element summary = parse(jobInfo.getContent().get(0));
        assertEquals("2048", summary.getChildText("bytesProcessed"));
        assertNull(summary.getChild("bytesBilled"));
        assertEquals("false", summary.getChildText("cached"));
    }

    @Test
    public void testJobWriterOutput() {
        Progress progress = chunks(420, 420);
        progress.setBytesProcessed(1073741824L);
        progress.setBytesBilled(1073741824L);
        progress.setCached(false);
        JobInfo jobInfo = JobInfoBuilder.build(status(ExecutionStatus.COMPLETED, progress));
        assertNotNull(jobInfo);
        assertEquals(2, jobInfo.getContent().size());

        Job job = mock(Job.class);
        when(job.getJobInfo()).thenReturn(jobInfo);

        Element element = new JobWriter().getJobInfo(job);
        assertNotNull(element);
        assertEquals("jobInfo", element.getName());
        List<String> names = element.getChildren().stream()
                .map(Element::getName)
                .collect(Collectors.toList());
        assertEquals(List.of("progress", "summary"), names);
    }
}

