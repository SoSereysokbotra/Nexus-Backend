package com.nexus.datalake.dataapi.repository;

import java.util.List;

import com.nexus.datalake.dataapi.config.DataApiProperties;

import org.jspecify.annotations.Nullable;

import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

/** Kafka Connect's REST API, for a stream connector's state (as {@code orchestration/healthcheck.py}). */
@Component
public class ConnectClient {

    /** A connector's state and its tasks' states; {@code reachable} is false if Connect did not answer. */
    public record ConnectorState(boolean reachable, @Nullable String state, List<String> taskStates) {

        public static ConnectorState unreachable() {
            return new ConnectorState(false, null, List.of());
        }
    }

    record Status(@Nullable State connector, @Nullable List<State> tasks) {
    }

    record State(@Nullable String state) {
    }

    private final RestClient client;

    public ConnectClient(DataApiProperties properties) {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(properties.connect().timeout());
        factory.setReadTimeout(properties.connect().timeout());
        this.client = RestClient.builder().baseUrl(properties.connect().url()).requestFactory(factory).build();
    }

    public ConnectorState state(String connector) {
        try {
            Status status = this.client.get().uri("/connectors/{name}/status", connector).retrieve().body(Status.class);
            if (status == null || status.connector() == null) {
                return ConnectorState.unreachable();
            }
            List<String> tasks = status.tasks() == null ? List.of()
                    : status.tasks().stream().map(task -> String.valueOf(task.state())).toList();
            return new ConnectorState(true, status.connector().state(), tasks);
        }
        catch (RestClientException exception) {
            return ConnectorState.unreachable();
        }
    }
}
