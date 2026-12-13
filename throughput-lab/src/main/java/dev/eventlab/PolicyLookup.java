package dev.eventlab;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import java.time.Duration;

@Component
@Profile("prepare")
class PolicyLookup {
    private final String mode;
    private final JdbcTemplate jdbc;
    private final StringRedisTemplate redis;
    private final MeterRegistry meters;
    PolicyLookup(@Value("${lab.policy:off}") String mode, JdbcTemplate jdbc,
                 StringRedisTemplate redis, MeterRegistry meters) {
        if (!java.util.Set.of("off", "db", "redis").contains(mode)) throw new IllegalArgumentException("Invalid policy mode");
        this.mode = mode; this.jdbc = jdbc; this.redis = redis; this.meters = meters;
    }
    void check() {
        if (mode.equals("off")) return;
        long start = System.nanoTime();
        String value = null;
        // A published revision is immutable. A different revision uses a different cache key.
        if (mode.equals("redis")) {
            try {
                value = redis.opsForValue().get("lab:policy:synthetic:1");
                meters.counter("lab.policy.cache", "result", value == null ? "miss" : "hit").increment();
            } catch (RuntimeException e) { meters.counter("lab.policy.cache", "result", "error").increment(); }
        }
        if (!"true".equals(value) && !"false".equals(value)) {
            value = jdbc.queryForObject("SELECT enabled::text FROM catalog.policies WHERE policy_id='synthetic' AND revision=1", String.class);
            if (mode.equals("redis")) {
                try { redis.opsForValue().set("lab:policy:synthetic:1", value, Duration.ofMinutes(5)); }
                catch (RuntimeException e) { meters.counter("lab.policy.cache", "result", "error").increment(); }
            }
        }
        meters.timer("lab.policy.lookup").record(System.nanoTime() - start, java.util.concurrent.TimeUnit.NANOSECONDS);
        if (!"true".equals(value)) throw new IllegalStateException("Synthetic policy disabled or missing");
    }
}
