package com.example.anomaly.service;

import com.example.anomaly.model.TransactionEvent;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
public class TransactionProducer {

    private static final String[] USERS =
            ("user_1001,user_2044,user_3099,user_4120,user_5088,user_6012,user_7733,user_8801,user_9024,"
                            + "user_1107,user_2233,user_3401,user_4555,user_5600,user_6789,user_7003,user_8150,"
                            + "user_9200,user_1033,user_2144,user_3208,user_4300,user_5555,user_6001,user_7890")
                    .split(",");

    private static final String[] MERCHANTS_FOOD = {
        "Bean There Cafe", "Slice House Pizza", "Tokyo Ramen Co", "Green Bowl Salads", "Midnight Diner"
    };
    private static final String[] MERCHANTS_RETAIL = {
        "Urban Threads", "GadgetSphere", "HomeNest", "Peak Sports Outlet", "Paper & Ink Books"
    };
    private static final String[] MERCHANTS_DIGITAL = {
        "CloudVault SaaS", "Pixel Games Store", "StreamFlix Premium", "DevTools Market", "CryptoLearn Pro"
    };
    private static final String[] MERCHANTS_TRAVEL = {
        "SkyBridge Airlines", "HarborLine Ferries", "RailExpress", "StayWell Hotels", "Wanderlust Rentals"
    };
    private static final String[] MERCHANTS_HEALTH = {
        "CityMed Pharmacy", "Pulse Gym", "BrightSmile Dental", "Zen Therapy Studio", "VitaLabs Diagnostics"
    };
    private static final String[] MERCHANTS_ENT = {
        "Neon Arena Tickets", "Echo Music Hall", "VR Arcade Zone", "ComicVerse Con", "Luna Cinema"
    };
    private static final String[] MERCHANTS_UTIL = {
        "PowerGrid Utilities", "MetroWater Co", "FiberNet ISP", "HeatWave Gas", "EcoCharge EV"
    };

    private static final String[] LOC_US = {
        "Austin, TX", "Seattle, WA", "Miami, FL", "Denver, CO", "Chicago, IL", "Boston, MA", "Portland, OR"
    };
    private static final String[] LOC_EU = {
        "Berlin, DE", "Amsterdam, NL", "Dublin, IE", "Lisbon, PT", "Madrid, ES", "Oslo, NO", "Prague, CZ"
    };
    private static final String[] LOC_ASIA = {
        "Tokyo, JP", "Singapore, SG", "Seoul, KR", "Bangkok, TH", "Mumbai, IN", "Sydney, AU", "Dubai, AE"
    };

    private final KafkaTemplate<String, TransactionEvent> kafkaTemplate;
    private final String rawTransactionsTopic;
    private final EventStore eventStore;

    private final Map<String, String> lastUserLocation = new ConcurrentHashMap<>();

    private TransactionEvent burstBlueprint;
    private int burstRemaining;

    public TransactionProducer(
            KafkaTemplate<String, TransactionEvent> kafkaTemplate,
            @Qualifier("rawTransactionsTopic") String rawTransactionsTopic,
            EventStore eventStore) {
        this.kafkaTemplate = kafkaTemplate;
        this.rawTransactionsTopic = rawTransactionsTopic;
        this.eventStore = eventStore;
    }

    @Scheduled(fixedRate = 1000)
    public void publishFakeTransaction() {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        TransactionEvent event;
        if (burstRemaining > 0 && burstBlueprint != null) {
            event = nextBurstClone();
        } else {
            double roll = random.nextDouble();
            if (roll < 0.08) {
                event = suspiciousHighAmount(random);
            } else if (roll < 0.15) {
                event = suspiciousLocationJump(random);
            } else if (roll < 0.22) {
                event = startBurstSequence(random);
            } else {
                event = normalTransaction(random);
            }
        }

        eventStore.appendRaw(event);
        kafkaTemplate.send(rawTransactionsTopic, event.getUserId(), event);
    }

    private TransactionEvent nextBurstClone() {
        TransactionEvent e =
                burstBlueprint.toBuilder().transactionId(UUID.randomUUID()).timestamp(Instant.now()).build();
        burstRemaining--;
        if (burstRemaining == 0) {
            burstBlueprint = null;
        }
        return e;
    }

    private TransactionEvent startBurstSequence(ThreadLocalRandom random) {
        TransactionEvent base = normalTransaction(random);
        burstBlueprint = base;
        burstRemaining = random.nextInt(4, 9);
        burstRemaining--;
        return base;
    }

    private TransactionEvent suspiciousHighAmount(ThreadLocalRandom random) {
        String userId = pickUserId(random);
        String category = pickWeightedCategory(random);
        String merchant = merchantForCategory(category, random);
        double amount = random.nextDouble(18_000, 92_000);
        String location = pickLocationAny(random);
        lastUserLocation.put(userId, location);
        return TransactionEvent.builder()
                .transactionId(UUID.randomUUID())
                .userId(userId)
                .amount(roundMoney(amount))
                .merchant(merchant)
                .location(location)
                .timestamp(Instant.now())
                .category(category)
                .build();
    }

    private TransactionEvent suspiciousLocationJump(ThreadLocalRandom random) {
        String userId;
        String oldLoc;
        if (lastUserLocation.isEmpty()) {
            TransactionEvent seed = normalTransaction(random);
            userId = seed.getUserId();
            oldLoc = seed.getLocation();
        } else {
            List<String> keys = new ArrayList<>(lastUserLocation.keySet());
            userId = keys.get(random.nextInt(keys.size()));
            oldLoc = lastUserLocation.get(userId);
        }

        String newLoc = pickDistantRegion(oldLoc, random);
        String category = "TRAVEL";
        String merchant = MERCHANTS_TRAVEL[random.nextInt(MERCHANTS_TRAVEL.length)];
        double amount = random.nextDouble(220, 2400);
        lastUserLocation.put(userId, newLoc);

        return TransactionEvent.builder()
                .transactionId(UUID.randomUUID())
                .userId(userId)
                .amount(roundMoney(amount))
                .merchant(merchant)
                .location(newLoc)
                .timestamp(Instant.now())
                .category(category)
                .build();
    }

    private TransactionEvent normalTransaction(ThreadLocalRandom random) {
        String userId = pickUserId(random);
        String category = pickWeightedCategory(random);
        String merchant = merchantForCategory(category, random);
        double amount = amountForCategory(category, random);
        String location = pickLocationAny(random);
        lastUserLocation.put(userId, location);

        return TransactionEvent.builder()
                .transactionId(UUID.randomUUID())
                .userId(userId)
                .amount(roundMoney(amount))
                .merchant(merchant)
                .location(location)
                .timestamp(Instant.now())
                .category(category)
                .build();
    }

    private String pickUserId(ThreadLocalRandom random) {
        return USERS[random.nextInt(USERS.length)];
    }

    private String pickWeightedCategory(ThreadLocalRandom random) {
        double r = random.nextDouble();
        if (r < 0.22) {
            return "FOOD";
        }
        if (r < 0.40) {
            return "RETAIL";
        }
        if (r < 0.55) {
            return "DIGITAL";
        }
        if (r < 0.68) {
            return "TRAVEL";
        }
        if (r < 0.80) {
            return "HEALTH";
        }
        if (r < 0.92) {
            return "ENTERTAINMENT";
        }
        return "UTILITIES";
    }

    private String merchantForCategory(String category, ThreadLocalRandom random) {
        return switch (category) {
            case "FOOD" -> pick(MERCHANTS_FOOD, random);
            case "RETAIL" -> pick(MERCHANTS_RETAIL, random);
            case "DIGITAL" -> pick(MERCHANTS_DIGITAL, random);
            case "TRAVEL" -> pick(MERCHANTS_TRAVEL, random);
            case "HEALTH" -> pick(MERCHANTS_HEALTH, random);
            case "ENTERTAINMENT" -> pick(MERCHANTS_ENT, random);
            case "UTILITIES" -> pick(MERCHANTS_UTIL, random);
            default -> pick(MERCHANTS_RETAIL, random);
        };
    }

    private String pick(String[] arr, ThreadLocalRandom random) {
        return arr[random.nextInt(arr.length)];
    }

    private double amountForCategory(String category, ThreadLocalRandom random) {
        double jitter = 1 + (random.nextDouble(0.12) - 0.06);
        double base =
                switch (category) {
                    case "FOOD" -> random.nextDouble(4.5, 95);
                    case "RETAIL" -> random.nextDouble(12, 420);
                    case "DIGITAL" -> random.nextDouble(2.99, 199);
                    case "TRAVEL" -> random.nextDouble(89, 2100);
                    case "HEALTH" -> random.nextDouble(15, 380);
                    case "ENTERTAINMENT" -> random.nextDouble(11, 280);
                    case "UTILITIES" -> random.nextDouble(35, 310);
                    default -> random.nextDouble(10, 200);
                };
        return base * jitter;
    }

    private String pickLocationAny(ThreadLocalRandom random) {
        int bucket = random.nextInt(3);
        if (bucket == 0) {
            return pick(LOC_US, random);
        }
        if (bucket == 1) {
            return pick(LOC_EU, random);
        }
        return pick(LOC_ASIA, random);
    }

    private String pickDistantRegion(String oldLoc, ThreadLocalRandom random) {
        boolean oldUs = isUsLocation(oldLoc);
        for (int i = 0; i < 12; i++) {
            String candidate =
                    oldUs
                            ? (random.nextBoolean() ? pick(LOC_ASIA, random) : pick(LOC_EU, random))
                            : pick(LOC_US, random);
            if (!candidate.equals(oldLoc)) {
                return candidate;
            }
        }
        return pick(LOC_ASIA, random);
    }

    private boolean isUsLocation(String loc) {
        for (String s : LOC_US) {
            if (s.equals(loc)) {
                return true;
            }
        }
        return loc.contains(", TX")
                || loc.contains(", WA")
                || loc.contains(", FL")
                || loc.contains(", CO")
                || loc.contains(", IL")
                || loc.contains(", MA")
                || loc.contains(", OR");
    }

    private static double roundMoney(double v) {
        return Math.round(v * 100.0) / 100.0;
    }
}
