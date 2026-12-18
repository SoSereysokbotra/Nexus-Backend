package com.nexus.datalake.dataapi.repository;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import com.nexus.datalake.dataapi.config.DataApiProperties;

import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

/**
 * Reads the stream lag gauge from Prometheus' HTTP API (spec §12.1, §7.6). Only the background
 * poller calls it; a request never waits on Prometheus.
 */
@Component
public class PrometheusClient {

    record Response(String status, Data data) {
    }

    record Data(String resultType, List<Result> result) {
    }

    record Result(Map<String, String> metric, List<Object> value) {
    }

    private final RestClient client;

    public PrometheusClient(DataApiProperties properties) {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(properties.prometheus().timeout());
        factory.setReadTimeout(properties.prometheus().timeout());
        this.client = RestClient.builder().baseUrl(properties.prometheus().url()).requestFactory(factory).build();
    }

    public Optional<Long> streamLag(String stream) {
        String query = "edl_stream_lag_events{stream=\"" + stream + "\"}";
        try {
            Response response = this.client.get()
                    .uri(uriBuilder -> uriBuilder.path("/api/v1/query").queryParam("query", "{query}").build(query))
                    .retrieve()
                    .body(Response.class);
            if (response == null || response.data() == null || response.data().result() == null
                    || response.data().result().isEmpty()) {
                return Optional.empty();
            }
            List<Object> value = response.data().result().getFirst().value();
            if (value == null || value.size() < 2 || value.get(1) == null) {
                return Optional.empty();
            }
            return Optional.of(Math.round(Double.parseDouble(String.valueOf(value.get(1)))));
        }
        catch (RestClientException | NumberFormatException exception) {
            return Optional.empty();
        }
    }
}
