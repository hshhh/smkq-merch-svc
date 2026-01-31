package com.cpit.batch.service.business.es.processor;

import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._helpers.bulk.BulkIngester;
import co.elastic.clients.elasticsearch._helpers.bulk.BulkListener;
import co.elastic.clients.elasticsearch.core.BulkRequest;
import co.elastic.clients.elasticsearch.core.BulkResponse;
import co.elastic.clients.elasticsearch.core.bulk.BulkOperation;
import co.elastic.clients.elasticsearch.core.bulk.BulkResponseItem;
import com.cpit.batch.service.business.es.callback.BulkBatchCallback;
import com.cpit.batch.service.business.es.config.MerchantSyncProperties;
import com.cpit.batch.service.business.es.domain.dto.BulkContext;
import com.cpit.batch.service.business.es.domain.dto.BulkResultContext;
import com.cpit.batch.service.business.es.domain.dto.FailedItem;
import com.cpit.batch.service.business.es.domain.enumeration.EsFailureStatus;
import com.google.common.util.concurrent.RateLimiter;
import jakarta.annotation.PostConstruct;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import org.elasticsearch.client.RequestOptions;

import org.jetbrains.annotations.Nullable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import javax.annotation.Nonnull;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;


/**
 * ES 批量处理器工厂
 *
 * @author huangshihao
 */
@Component
@Slf4j
@SuppressWarnings("deprecation")
public class BulkProcessorFactory {

    @Autowired
    private ElasticsearchClient client;

    @Autowired
    private MerchantSyncProperties syncProperties;

    // 初始化速率 每秒允许推送 n 条记录
    @Getter
    private RateLimiter globalRateLimiter;

    // 信号量控制：针对 8G内存，限制10万条积压，约占 200M - 400M
    @Getter
    private Semaphore globalPermits;

    private final ConcurrentHashMap<Integer, BulkIngester<BulkContext>> processorMap = new ConcurrentHashMap<>();

    @PostConstruct
    public void init() {
        globalRateLimiter = RateLimiter.create(syncProperties.getRateInitLimit());
        globalPermits = new Semaphore(syncProperties.getMaxPendingDocs(), true);
    }

    /**
     * 动态调节速率
     * @param isSlowDown 是否慢下来
     */
    public void adjustRate(boolean isSlowDown) {
        double currentRate = globalRateLimiter.getRate();
        if (isSlowDown) {
            // 发现超时，速率减半
            globalRateLimiter.setRate(Math.max(syncProperties.getRateMinLimit(), currentRate / 2));
        } else {
            // 逐步提升速率
            globalRateLimiter.setRate(Math.min(syncProperties.getRateMaxLimit(), currentRate * 1.05));
        }
    }

    /**
     * 获取所有批量处理器
     * @return 所有批量处理器
     */
    public Collection<BulkIngester<BulkContext>> getAllProcessors() {
        return processorMap.values();
    }

    /**
     * 获取或创建批量处理器
     * @param partitionId 分区 id
     * @param callback 批量回调
     * @return 批量处理器
     */
    public BulkIngester<BulkContext> getOrCreateProcessor(int partitionId, BulkBatchCallback callback) {

        // 检查是否已存在处理器
         BulkIngester<BulkContext> bulkProcessor = processorMap.get(partitionId);
        // 如果存在则直接返回
        if (bulkProcessor != null) {
            return bulkProcessor;
        }

        // 设置批量处理器监听器
        BulkListener<BulkContext> listener = new BulkListener<>() {

            @Override
            public void beforeBulk(long executionId, BulkRequest bulkRequest, List<BulkContext> contexts) {
                Long taskId = !contexts.isEmpty() ? contexts.getLast().taskIdOpt().orElse(-1L) : null;
                log.debug("Task {} Partition {}: 开始发送批次 {}，size: {}",
                        taskId, partitionId, executionId, bulkRequest.operations().size());
            }

            @Override
            public void afterBulk(long executionId, BulkRequest request, List<BulkContext> contexts ,BulkResponse response) {
                if (callback == null || request.operations().isEmpty()) {
                    return;
                }

                List<String> successIds = response.items().stream()
                        .filter(item -> item.error() == null)
                        .map(BulkResponseItem::id)
                        .toList();

                List<FailedItem> failItems = response.items().stream()
                        .filter(item -> item.error() != null)
                        .map(item -> FailedItem.of(item.id(), item.error().reason()))
                        .toList();

                Long lastDbId = contexts.isEmpty() ? null : contexts.getLast().lastDbId();
                Long taskId = contexts.isEmpty() ? null : contexts.getLast().taskIdOpt().orElse(-1L);

                BulkResultContext resultContext = new BulkResultContext(taskId != null ? taskId : -1L,
                        partitionId,
                        lastDbId,
                        successIds,
                        failItems,
                        null);

                try {
                    callback.handleBatchResult(resultContext);
                } catch (Exception e) {
                    log.error("taskId = {}, partitionId = {}, 批次{}回调处理部分失败执行异常", taskId, partitionId, executionId);
                } finally {
                    globalPermits.release(request.operations().size());
                }
            }

            @Override
            public void afterBulk(long executionId, BulkRequest request, List<BulkContext> contexts,
                                  Throwable failure) {
                log.error("Bulk submission failed due to transport error: ID={}",
                        executionId, failure);

                EsFailureStatus status = EsErrorAnalyzer.analyze(failure);

                if (status == EsFailureStatus.TIMEOUT || status == EsFailureStatus.DOWN) {
                    log.warn("Partition {}: " + "触发超时减速保护...", partitionId);
                    adjustRate(true);
                }

                if (callback == null || request.operations().isEmpty()) {
                    return;
                }

                List<FailedItem> failedItems = request.operations().stream().
                        map(r -> FailedItem.of(extractId(r), "网络连接错误")).collect(Collectors.toList());

                Long lastDbId = contexts.isEmpty() ? null : contexts.getLast().lastDbId();
                Long taskId = contexts.isEmpty() ? null : contexts.getLast().taskIdOpt().orElse(-1L);

                BulkResultContext context = new BulkResultContext(taskId != null ? taskId : -1L,
                        partitionId, lastDbId, new ArrayList<>(), failedItems,
                        failure.getMessage());
                try {
                    callback.handleBatchResult(context);
                } catch (Exception e) {
                    log.error("taskId = {}, partitionId = {}, 批次{}回调处理全部失败执行异常", taskId, partitionId, executionId);
                } finally {
                    globalPermits.release(request.operations().size());
                }
            }
        };

        // 构建批量处理器
        bulkProcessor = BulkIngester.of(b -> b
                        .client(client)
                        .listener(listener)
                        .maxOperations(syncProperties.getBulkActions())
                        .maxSize(15 * 1024 * 1024)
                        .flushInterval(5, TimeUnit.SECONDS)
                        // 保持有序
                        .maxConcurrentRequests(1)
                );
        processorMap.putIfAbsent(partitionId, bulkProcessor);
        return bulkProcessor;
    }


    private String extractId(BulkOperation op) {
        if (op.isIndex()) {
            return op.index().id();
        }
        if (op.isUpdate()) {
            return op.update().id();
        }
        if (op.isDelete()) {
            return op.delete().id();
        }
        return null;
    }
}
