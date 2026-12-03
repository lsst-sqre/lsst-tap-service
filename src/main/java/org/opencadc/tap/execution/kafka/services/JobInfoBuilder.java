package org.opencadc.tap.execution.kafka.services;

import ca.nrc.cadc.uws.JobInfo;
import java.math.BigDecimal;
import java.math.RoundingMode;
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
        if (status == null) {
            return null;
        }
        JobStatus.QueryInfo.Progress progress = status.getQueryInfo() != null
                ? status.getQueryInfo().getProgress()
                : null;
        if (progress == null && status.getTimings() == null && status.getResultInfo() == null) {
            return null;
        }

        JobInfo jobInfo = new JobInfo(CONTENT_TYPE, true);

        if (progress != null) {
            Element progressElement = buildProgress(progress);
            if (progressElement != null) {
                jobInfo.getContent().add(toXml(progressElement));
            }
        }

        if (JobStatus.ExecutionStatus.isTerminal(status.getStatus())) {
            Element summaryElement = buildSummary(status);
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
     * Values the backend did not report are left out.
     */
    static Element buildSummary(JobStatus status) {
        Element element = new Element("summary");

        JobStatus.Timings timings = status.getTimings();
        if (timings != null) {
            if (timings.getQueryExecutionMs() != null) {
                addChild(element, "queryExecutionSeconds", toSeconds(timings.getQueryExecutionMs()));
            }
            if (timings.getResultPreparationMs() != null) {
                addChild(element, "resultPreparationSeconds", toSeconds(timings.getResultPreparationMs()));
            }
        }

        JobStatus.ResultInfo resultInfo = status.getResultInfo();
        if (resultInfo != null) {
            if (resultInfo.getTotalRows() != null) {
                addChild(element, "rowCount", String.valueOf(resultInfo.getTotalRows()));
            }
            if (resultInfo.getTotalBytes() != null) {
                addChild(element, "resultSizeBytes", String.valueOf(resultInfo.getTotalBytes()));
            }
        }

        JobStatus.QueryInfo.Progress progress = status.getQueryInfo() != null
                ? status.getQueryInfo().getProgress()
                : null;
        if (progress != null) {
            if (progress.getBytesProcessed() != null) {
                addChild(element, "bytesProcessed", String.valueOf(progress.getBytesProcessed()));
            }
            if (progress.getCached() != null) {
                addChild(element, "cached", String.valueOf(progress.getCached()));
            }
        }

        return element.getChildren().isEmpty() ? null : element;
    }

    /**
     * Convert milliseconds to seconds with two decimals, for example 6650 to 6.65.
     */
    static String toSeconds(long millis) {
        return BigDecimal.valueOf(millis)
                .movePointLeft(3)
                .setScale(2, RoundingMode.HALF_UP)
                .toPlainString();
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
