package com.cpit.batch.service.business.es.consumer;

import cn.hutool.json.JSONUtil;
import co.elastic.clients.elasticsearch._helpers.bulk.BulkIngester;
import co.elastic.clients.elasticsearch.core.bulk.BulkOperation;
import com.cpit.batch.service.business.es.domain.dto.BulkContext;
import com.cpit.batch.service.business.es.entity.MerchantShort;
import com.cpit.batch.service.business.es.processor.BulkProcessorFactory;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.util.concurrent.RateLimiter;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.Semaphore;

/**
 * 增量同步消费
 *
 * @author huangshihao
 */
@Component
@Slf4j
public class MerchantBulkIncrementalConsumer {

    @Autowired
    private BulkProcessorFactory bulkProcessorFactory;

    @Autowired
    private ObjectMapper objectMapper;

    @Value("${merchant.sync.target-index:merchant_info}")
    private String targetIndexName;

    private BulkIngester<BulkContext> processor;

    private Semaphore semaphore;

    private RateLimiter rateLimiter;


    @PostConstruct
    public void init() {
        this.processor = bulkProcessorFactory.getOrCreateProcessor(0L, -1, context -> {
            if (!context.getFailedItems().isEmpty()) {
                // TODO 记录入库，由重试服务尝试
                log.error("增量同步存在失败记录, size = {}", context.getFailedItems().size());
            }
        });
        this.semaphore = bulkProcessorFactory.getGlobalPermits();
        this.rateLimiter = bulkProcessorFactory.getGlobalRateLimiter();
    }

    @KafkaListener(topics = "dbserver1.public.merchant_info", groupId = "merchant-sync-group")
    public void onMessageBatch(List<ConsumerRecord<String,String>> records, Acknowledgment ack) {
        try {
            rateLimiter.acquire(records.size());
            semaphore.acquire(records.size());

            for (ConsumerRecord<String, String> record : records) {
               String value = record.value();
               log.info("消费对象为：{}", value);

                JsonNode node = objectMapper.readTree(value);
                String op = node.has("__op") ? node.get("__op").asText() : "u";

                MerchantShort merch = JSONUtil.toBean(value, MerchantShort.class);
                String esId = merch.getMerchNo();
                BulkOperation bulkOp;
                if ("d".equals(op)) {
                    bulkOp = BulkOperation.of(o ->
                            o.delete(d -> d.index(targetIndexName)
                                    .id(esId)));
                } else {
                    bulkOp = BulkOperation.of(o -> o.index(i -> i
                            .index(targetIndexName)
                            .id(esId)
                            .document(merch.buildMapWithoutId())
                    ));
                }
                processor.add(bulkOp, new BulkContext(merch.getId()));
            }
            // 批量模式下手动提交位点
            ack.acknowledge();
        } catch (Exception e) {
           log.error("增量批次处理异常", e);
        }
    }

}
