package com.cpit.batch.service.business.es;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Spring Boot main application class for Merchant ES Sync
 *
 * @author Merchant ES Sync Team
 */
@SpringBootApplication
@EnableScheduling
public class MerchantEsSyncApplication {

    public static void main(String[] args) {
        SpringApplication.run(MerchantEsSyncApplication.class, args);
    }
}