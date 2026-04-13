package com.example.anomaly.service;

import com.example.anomaly.model.ScoredEvent;
import com.example.anomaly.model.TransactionEvent;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.stereotype.Service;

@Service
public class AnomalyScoringService {

    private static final double THRESHOLD = 0.7;
    private static final ZoneId LOCAL = ZoneId.systemDefault();

    private final ConcurrentHashMap<String, UserState> stateByUserId = new ConcurrentHashMap<>();

    /**
     * Scores a transaction using in-memory per-user history, then updates that history.
     */
    public ScoredEvent score(TransactionEvent event) {
        UserState state = stateByUserId.computeIfAbsent(event.getUserId(), id -> new UserState());
        synchronized (state) {
            Instant now = event.getTimestamp();
            pruneOlderThan(state.recentEventTimes, now.minusSeconds(60));

            List<String> reasons = new ArrayList<>();
            double score = 0.0;

            if (event.getAmount() > 1000) {
                score += 0.4;
                reasons.add("Amount over $1,000");
            }
            if (event.getAmount() > 2000) {
                score += 0.2;
                reasons.add("Additional amount risk over $2,000");
            }

            if (state.lastLocation != null && !state.lastLocation.equals(event.getLocation())) {
                score += 0.3;
                reasons.add("Location differs from this user's previous transaction");
            }

            if (state.recentEventTimes.size() >= 3) {
                score += 0.3;
                reasons.add("More than 3 transactions in the last 60 seconds for this user");
            }

            int hour = ZonedDateTime.ofInstant(now, LOCAL).getHour();
            if (hour >= 1 && hour < 5) {
                score += 0.1;
                reasons.add("Transaction between 1:00 AM and 5:00 AM (local time)");
            }

            boolean anomaly = score >= THRESHOLD;

            state.lastLocation = event.getLocation();
            state.recentEventTimes.addLast(now);

            return ScoredEvent.builder()
                    .transaction(event)
                    .anomalyScore(score)
                    .anomaly(anomaly)
                    .reasons(List.copyOf(reasons))
                    .build();
        }
    }

    private static void pruneOlderThan(Deque<Instant> times, Instant cutoffExclusive) {
        while (!times.isEmpty() && times.peekFirst().isBefore(cutoffExclusive)) {
            times.pollFirst();
        }
    }

    private static final class UserState {
        String lastLocation;
        final Deque<Instant> recentEventTimes = new ArrayDeque<>();
    }
}
