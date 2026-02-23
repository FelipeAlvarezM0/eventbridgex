package com.felipealvarez.platform.eventbridgex.core.application.model;

public record ProcessingDecision(DecisionType type, String reasonCode, int durationMs) {

    public static ProcessingDecision success(int durationMs) {
        return new ProcessingDecision(DecisionType.SUCCESS, "SUCCESS", durationMs);
    }

    public static ProcessingDecision duplicate(int durationMs) {
        return new ProcessingDecision(DecisionType.DUPLICATE, "DUPLICATE_EVENT", durationMs);
    }

    public static ProcessingDecision retry(String reasonCode, int durationMs) {
        return new ProcessingDecision(DecisionType.RETRY, reasonCode, durationMs);
    }

    public static ProcessingDecision dlq(String reasonCode, int durationMs) {
        return new ProcessingDecision(DecisionType.DLQ, reasonCode, durationMs);
    }
}
