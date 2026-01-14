package com.cpit.batch.service.business.es.config;


import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "es.merchant.sync")
public class MerchantSyncProperties {

    private int bulkActions = 5000;

    private int maxPendingDocs = 200000;

    private int totalPartitions = 15;

    private int batchSize = 7500;

    private int rateInitLimit = 30000;

    private int rateMaxLimit =  80000;

    private int rateMinLimit = 2000;
}
