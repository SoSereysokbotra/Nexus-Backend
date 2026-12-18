package com.nexus.datalake.dataapi.service;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import com.nexus.datalake.dataapi.repository.PrometheusClient;

import org.jspecify.annotations.Nullable;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Keeps each stream's consumer lag from Prometheus, polled in the background (spec §7.6, §12.1).
 * When Prometheus is off or has no sample for a stream, that stream's lag is unknown (null): a
 * request never waits on Prometheus, and the monitoring profile stays optional.
 */
@Component
public class StreamLagWatcher {

    private final PrometheusClient prometheus;

    private final Map<String, Long> last = new ConcurrentHashMap<>();

    public StreamLagWatcher(PrometheusClient prometheus) {
        this.prometheus = prometheus;
    }

    /** Reads every stream's lag, first at start, then this long after the last read ended. */
    @Scheduled(fixedDelayString = "${nexus.data-api.prometheus-poll-interval:PT30S}")
    public void poll() {
        for (StreamService.Stream stream : StreamService.STREAMS) {
            Optional<Long> lag = this.prometheus.streamLag(stream.name());
            if (lag.isPresent()) {
                this.last.put(stream.name(), lag.get());
            }
            else {
                this.last.remove(stream.name());
            }
        }
    }

    /** The stream's lag at the last read, or null when Prometheus has not reported it. */
    public @Nullable Long lag(String stream) {
        return this.last.get(stream);
    }
}
