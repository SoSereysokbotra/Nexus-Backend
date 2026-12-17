package com.nexus.datalake.dataapi.service;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import com.nexus.datalake.dataapi.repository.ConnectClient;
import com.nexus.datalake.dataapi.repository.ConnectClient.ConnectorState;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Keeps the stream connectors' last known state, read from Kafka Connect in the background, so
 * no request waits on Connect. When Connect is not running, Docker's DNS takes 3 to 7 seconds to
 * say its name is unknown, and the JVM remembers that answer for 10 seconds only: asked during a
 * request, it made the platform summary miss the frontend's 8-second limit.
 */
@Component
public class ConnectorWatcher {

    private final ConnectClient connect;

    private final Map<String, ConnectorState> last = new ConcurrentHashMap<>();

    public ConnectorWatcher(ConnectClient connect) {
        this.connect = connect;
    }

    /** Reads every stream's connector, first at start, then this long after the last read ended. */
    @Scheduled(fixedDelayString = "${nexus.data-api.connector-poll-interval:PT30S}")
    public void poll() {
        for (StreamService.Stream stream : StreamService.STREAMS) {
            this.last.put(stream.connector(), this.connect.state(stream.connector()));
        }
    }

    /** The connector's state at the last read; {@link ConnectorState#notChecked()} before the first. */
    public ConnectorState state(String connector) {
        return this.last.getOrDefault(connector, ConnectorState.notChecked());
    }
}
