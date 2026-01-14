package com.cpit.batch.service.business.es.config;

import org.apache.http.HttpHost;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.impl.nio.client.HttpAsyncClientBuilder;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestClientBuilder;
import org.elasticsearch.client.RestHighLevelClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.elasticsearch.config.AbstractElasticsearchConfiguration;

import java.time.Duration;

@SuppressWarnings("deprecation")
@Configuration
public class ElasticsearchConfig extends AbstractElasticsearchConfiguration {

    @Value("${spring.elasticsearch.uris}")
    private String elasticsearchUris;

    @Bean
    @Override
    public RestHighLevelClient elasticsearchClient() {
        RestClientBuilder builder = RestClient.builder(
                HttpHost.create(elasticsearchUris)
        );

        // Set timeout configurations
        builder.setRequestConfigCallback(requestConfigBuilder -> {
            return requestConfigBuilder
                    .setConnectTimeout(10000) // 10 seconds
                    .setSocketTimeout(60000) // 60 seconds
                    .setConnectionRequestTimeout(5000); // 5 seconds
        });

        // Set async client configuration
        builder.setHttpClientConfigCallback(httpClientBuilder -> {
            return httpClientBuilder
                    .setMaxConnTotal(30)
                    .setMaxConnPerRoute(10);
        });

        return new RestHighLevelClient(builder);
    }
}
