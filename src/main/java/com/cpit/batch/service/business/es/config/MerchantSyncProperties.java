package com.cpit.batch.service.business.es.config;


import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * 同步参数
 * @author huangshihao
 */
@Data
@Component
@ConfigurationProperties(prefix = "es.merchant.sync")
public class MerchantSyncProperties {

    // 批量操作数量
    private int bulkActions = 5000;

    // 最大待处理文档数量
    private int maxPendingDocs = 200000;

    // 总分区数
    private int totalPartitions = 15;

    // 每个分区的批量操作数量
    private int batchSize = 7500;

    // 初始速率限制
    private int rateInitLimit = 30000;

    // 最大速率限制
    private int rateMaxLimit =  80000;

    // 最小速率限制
    private int rateMinLimit = 2000;
}
