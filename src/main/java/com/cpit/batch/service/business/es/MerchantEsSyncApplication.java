package com.cpit.batch.service.business.es;

import org.mybatis.spring.annotation.MapperScan;
import org.mybatis.spring.annotation.MapperScans;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.FilterType;
import org.springframework.data.elasticsearch.repository.ElasticsearchRepository;
import org.springframework.data.elasticsearch.repository.config.EnableElasticsearchRepositories;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Spring Boot main application class for Merchant ES Sync
 *
 * @author Merchant ES Sync Team
 */
@SpringBootApplication
@EnableScheduling
@EnableElasticsearchRepositories(
        basePackages = "com.cpit.batch.service.business.es.repository")
public class MerchantEsSyncApplication {

    public static void main(String[] args) {
        SpringApplication.run(MerchantEsSyncApplication.class, args);
    }
}