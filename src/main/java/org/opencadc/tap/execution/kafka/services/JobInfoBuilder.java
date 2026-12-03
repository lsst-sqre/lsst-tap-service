package org.opencadc.tap.execution.kafka.services;

import ca.nrc.cadc.uws.JobInfo;
import org.jdom2.Element;
import org.jdom2.output.Format;
import org.jdom2.output.XMLOutputter;
import org.opencadc.tap.execution.kafka.messages.JobStatus;

/**
 * Builds the UWS jobInfo for a job from a Kafka status update.
 *
 * The jobInfo will hold two elements, a progress and a summary element.
 * uws:jobInfo:
 *
 * progress: how far along a running query is.
 * summary: final numbers for a finished query.
 *
 * @author stvoutsin
 */
public final class JobInfoBuilder {

    static final String CONTENT_TYPE = "text/xml";

    private JobInfoBuilder() {
    }

    /**
     * Build the jobInfo for a status update.
     *
     * @param status the status update
     * @return the jobInfo, or null if the update has nothing to report, in
     *         which case the job keeps its previous jobInfo
     */
    public static JobInfo build(JobStatus status) {
        if (status == null || status.getQueryInfo() == null) {
            return null;
        }
        JobStatus.QueryInfo.Progress progress = status.getQueryInfo().getProgress();
        if (progress == null) {
            return null;
        }

        JobInfo jobInfo = new JobInfo(CONTENT_TYPE, true);

        Element progressElement = buildProgress(progress);
        if (progressElement != null) {
            jobInfo.getContent().add(toXml(progressElement));
        }

        if (JobStatus.ExecutionStatus.isTerminal(status.getStatus())) {
            Element summaryElement = buildSummary(progress);
            if (summaryElement != null) {
                jobInfo.getContent().add(toXml(summaryElement));
            }
        }

        if (jobInfo.getContent().isEmpty()) {
            return null;
        }
        return jobInfo;
    }

    /**
     * Build the progress element.
     *
     * Qserv reports chunks, which map onto percentComplete, itemsProcessed
     * and totalItems. For BigQuery there is currently no progress information we can 
     * retrieve, so this is empty.
     */
    static Element buildProgress(JobStatus.QueryInfo.Progress progress) {
        Element element = new Element("progress");

        Integer totalChunks = progress.getTotalChunks();
        Integer completedChunks = progress.getCompletedChunks();
        if (totalChunks != null && completedChunks != null && totalChunks > 0) {
            long percent = Math.round(completedChunks * 100.0 / totalChunks);
            addChild(element, "percentComplete", String.valueOf(percent));
            addChild(element, "itemsProcessed", String.valueOf(completedChunks));
            addChild(element, "totalItems", String.valueOf(totalChunks));
        }

        return element.getChildren().isEmpty() ? null : element;
    }

    /**
     * Build the summary element for a finished query.
     *
     * Values the backend did not report are left out, so a Qserv job has no
     * summary for now.
     */
    static Element buildSummary(JobStatus.QueryInfo.Progress progress) {
        Element element = new Element("summary");

        if (progress.getBytesProcessed() != null) {
            addChild(element, "bytesProcessed", String.valueOf(progress.getBytesProcessed()));
        }
        if (progress.getBytesBilled() != null) {
            addChild(element, "bytesBilled", String.valueOf(progress.getBytesBilled()));
        }
        if (progress.getCached() != null) {
            addChild(element, "cached", String.valueOf(progress.getCached()));
        }

        return element.getChildren().isEmpty() ? null : element;
    }

    private static void addChild(Element parent, String name, String text) {
        Element child = new Element(name);
        child.setText(text);
        parent.addContent(child);
    }

    private static String toXml(Element element) {
        return new XMLOutputter(Format.getCompactFormat()).outputString(element);
    }
}
