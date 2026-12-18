package com.nexus.datalake.dataapi.service;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;

import com.nexus.datalake.dataapi.config.DataApiProperties;
import com.nexus.datalake.dataapi.repository.ConnectClient.ConnectorState;
import com.nexus.datalake.dataapi.repository.GoldRepository;
import com.nexus.datalake.dataapi.view.PlatformView;

import org.jspecify.annotations.Nullable;

import org.springframework.stereotype.Service;

/**
 * The two streams' health (ADR-012), from what the service can see: the Debezium connector's
 * state in Kafka Connect (as {@link ConnectorWatcher} last read it), the stream's last Bronze
 * commit, and consumer lag from Prometheus (as {@link StreamLagWatcher} last read it; null when
 * Prometheus or the metric is unavailable, or before the first poll).
 */
@Service
public class StreamService {

    public static final String HEALTHY = "HEALTHY";

    public static final String DEGRADED = "DEGRADED";

    public static final String DOWN = "DOWN";

    /** As {@code orchestration/healthcheck.py} STREAMS: query name, connector, Bronze table. */
    public record Stream(String name, String connector, String bronzeTable) {
    }

    public static final List<Stream> STREAMS = List.of(
            new Stream("stream_payments_cdc", "payments-cdc", "payments_cdc"),
            new Stream("stream_policy_events", "policy-outbox", "policy_events"));

    private static final List<String> ORDER = List.of(HEALTHY, DEGRADED, DOWN);

    private final ConnectorWatcher connect;

    private final StreamLagWatcher lag;

    private final GoldRepository gold;

    private final Duration staleAfter;

    private final Clock clock;

    public StreamService(ConnectorWatcher connect, StreamLagWatcher lag, GoldRepository gold,
            DataApiProperties properties, Clock clock) {
        this.connect = connect;
        this.lag = lag;
        this.gold = gold;
        this.staleAfter = properties.streamStaleAfter();
        this.clock = clock;
    }

    public List<PlatformView.Stream> streams() {
        Instant now = this.clock.instant();
        return STREAMS.stream().map(stream -> health(stream, now)).toList();
    }

    private PlatformView.Stream health(Stream stream, Instant now) {
        PlatformView.Check connector = connectorCheck(stream.connector(), this.connect.state(stream.connector()));
        Instant lastCommit = this.gold.lastBronzeCommit(stream.bronzeTable()).orElse(null);
        PlatformView.Check commits = commitCheck(stream.bronzeTable(), lastCommit, now, this.staleAfter);
        List<PlatformView.Check> checks = List.of(connector, commits);
        return new PlatformView.Stream(stream.name(), worst(checks), lastCommit, this.lag.lag(stream.name()), checks);
    }

    static PlatformView.Check connectorCheck(String name, ConnectorState state) {
        if (!state.checked()) {
            return new PlatformView.Check("connector", DEGRADED,
                    "Kafka Connect has not been checked yet for " + name + ": the service has just started.");
        }
        if (!state.reachable()) {
            return new PlatformView.Check("connector", DOWN, "Kafka Connect did not answer for " + name + ".");
        }
        long running = state.taskStates().stream().filter("RUNNING"::equals).count();
        String detail = name + " is " + state.state() + ", " + running + " of " + state.taskStates().size()
                + " tasks running.";
        if ("RUNNING".equals(state.state()) && !state.taskStates().isEmpty() && running == state.taskStates().size()) {
            return new PlatformView.Check("connector", HEALTHY, detail);
        }
        if ("FAILED".equals(state.state()) || "UNASSIGNED".equals(state.state()) || running == 0) {
            return new PlatformView.Check("connector", DOWN, detail);
        }
        return new PlatformView.Check("connector", DEGRADED, detail);
    }

    static PlatformView.Check commitCheck(String table, @Nullable Instant lastCommit, Instant now, Duration staleAfter) {
        if (lastCommit == null) {
            return new PlatformView.Check("bronze_commits", DEGRADED, "bronze." + table + " has no commits yet.");
        }
        Duration age = Duration.between(lastCommit, now);
        if (age.compareTo(staleAfter) > 0) {
            return new PlatformView.Check("bronze_commits", DEGRADED, "No commit to bronze." + table + " for "
                    + age.toMinutes() + " minutes: the stream is idle or stalled.");
        }
        return new PlatformView.Check("bronze_commits", HEALTHY,
                "Last commit to bronze." + table + " " + age.toMinutes() + " minutes ago.");
    }

    static String worst(List<PlatformView.Check> checks) {
        return checks.stream().map(PlatformView.Check::status).max(Comparator.comparingInt(ORDER::indexOf)).orElse(HEALTHY);
    }
}
