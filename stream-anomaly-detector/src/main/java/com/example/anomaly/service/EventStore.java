package com.example.anomaly.service;

import com.example.anomaly.model.ScoredEvent;
import com.example.anomaly.model.TransactionEvent;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.stereotype.Service;

@Service
public class EventStore {

    private static final int MAX_BUFFER = 100;

    private final Deque<TransactionEvent> latestRawEvents = new ArrayDeque<>(MAX_BUFFER);
    private final Deque<ScoredEvent> latestAnomalyAlerts = new ArrayDeque<>(MAX_BUFFER);
    private final AtomicLong totalEventCount = new AtomicLong();
    private final AtomicLong totalAnomalyCount = new AtomicLong();

    public synchronized void appendRaw(TransactionEvent event) {
        totalEventCount.incrementAndGet();
        latestRawEvents.addLast(event);
        while (latestRawEvents.size() > MAX_BUFFER) {
            latestRawEvents.removeFirst();
        }
    }

    public synchronized void appendAnomalyAlert(ScoredEvent scored) {
        if (!scored.isAnomaly()) {
            return;
        }
        totalAnomalyCount.incrementAndGet();
        latestAnomalyAlerts.addLast(scored);
        while (latestAnomalyAlerts.size() > MAX_BUFFER) {
            latestAnomalyAlerts.removeFirst();
        }
    }

    public synchronized List<TransactionEvent> getLatestRawEvents() {
        return Collections.unmodifiableList(new ArrayList<>(latestRawEvents));
    }

    public synchronized List<ScoredEvent> getLatestAnomalyAlerts() {
        return Collections.unmodifiableList(new ArrayList<>(latestAnomalyAlerts));
    }

    public long getTotalEventCount() {
        return totalEventCount.get();
    }

    public long getTotalAnomalyCount() {
        return totalAnomalyCount.get();
    }
}
