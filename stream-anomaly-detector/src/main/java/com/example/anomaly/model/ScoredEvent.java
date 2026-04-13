package com.example.anomaly.model;

import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ScoredEvent {

    /** Full transaction payload (all key fields). */
    private TransactionEvent transaction;

    private double anomalyScore;
    private boolean anomaly;
    /** Human-readable explanations for the score. */
    private List<String> reasons;
}
