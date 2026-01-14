package com.cpit.batch.service.business.es.processor;

import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.cpit.batch.service.business.es.callback.BulkBatchCallback;
import com.cpit.batch.service.business.es.config.MerchantSyncProperties;
import com.cpit.batch.service.business.es.domain.dto.BulkResultContext;
import com.cpit.batch.service.business.es.domain.dto.FailedItem;
import com.cpit.batch.service.business.es.domain.enumeration.EsFailureStatus;
import com.google.common.util.concurrent.RateLimiter;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkProcessor;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.TimeValue;
import org.jetbrains.annotations.Nullable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

@Component
@Slf4j
@SuppressWarnings("deprecation")
public class BulkProcessorFactory {

    @Autowired
    private RestHighLevelClient client;

    @Autowired
    private MerchantSyncProperties syncProperties;

    // 初始化速率 每秒允许推送 n 条记录
    private RateLimiter globalRateLimiter;

    // 信号量控制：针对 8G内存，限制10万条积压，约占 200M - 400M
    private Semaphore globalPermits;

    private final Map<Integer, BulkProcessor> processorMap = new ConcurrentHashMap<>();

    @PostConstruct
    public void init() {
        globalRateLimiter = RateLimiter.create(syncProperties.getRateInitLimit());
        globalPermits = new Semaphore(syncProperties.getMaxPendingDocs(), true);
    }

    public RateLimiter getGlobalRateLimiter() {
        return this.globalRateLimiter;
    }

    public Semaphore getGlobalPermits() {
        return this.globalPermits;
    }

    /**
     * 动态调节速率
     *
     * @param isSlowDown
     */
    public void adjustRate(boolean isSlowDown) {
        synchronized (globalRateLimiter) {
            double currentRate = globalRateLimiter.getRate();
            if (isSlowDown) {
                // 发现超时，速率减半
                globalRateLimiter.setRate(Math.max(syncProperties.getRateMinLimit(), currentRate / 2));
            } else {
                // 逐步提升速率
                globalRateLimiter.setRate(Math.min(syncProperties.getRateMaxLimit(), currentRate * 1.05));
            }
        }
    }

    public Collection<BulkProcessor> getAllProcessors() {
        return processorMap.values();
    }

    public BulkProcessor getOrCreateProcessor(long taskId, int partitionId, BulkBatchCallback callback) {
        BulkProcessor bulkProcessor = processorMap.get(partitionId);
        if (bulkProcessor != null) {
            return bulkProcessor;
        }
        BiConsumer<BulkRequest, ActionListener<BulkResponse>> bulkConsumer = (request, listener) -> {
            client.bulkAsync(request, RequestOptions.DEFAULT, listener);
        };
        BulkProcessor.Listener listener = new BulkProcessor.Listener() {
            @Override
            public void beforeBulk(long executionId, BulkRequest bulkRequest) {
                log.debug("Task {} Partition {}: 开始发送批次 {}", taskId, partitionId, executionId);
            }

            @Override
            public void afterBulk(long executionId, BulkRequest request, BulkResponse response) {
                try {
                    if (!response.hasFailures()) {
                        adjustRate(false);
                    }
                    if (callback == null || request.numberOfActions() == 0) {
                        return;
                    }
                    List<String> sucessdocIdList = Arrays.stream(response.getItems()).filter(resp -> !resp.isFailed()).
                            map(BulkItemResponse::getId).collect(Collectors.toList());
                    List<FailedItem> failedItems = Arrays.stream(response.getItems()).filter(BulkItemResponse::isFailed).
                            map(r -> FailedItem.of(r.getId(), r.getFailureMessage())).collect(Collectors.toList());
                    Long lastDbId = getLastDbId(request);
                    BulkResultContext context = new BulkResultContext(taskId, partitionId, lastDbId, sucessdocIdList, failedItems, "部分批次失败");
                    callback.handleBatchResult(context);

                } catch (Exception e) {
                    log.error("批次回调执行异常", e);
                } finally {
                    globalPermits.release(request.numberOfActions());
                }
            }

            @Override
            public void afterBulk(long executionId, BulkRequest request,
                                  Throwable failure) {
                log.error("Bulk submission failed due to transport error: ID={}",
                        executionId, failure);
                try {
                    EsFailureStatus status = EsErrorAnalyzer.analyze(failure);

                    if (status == EsFailureStatus.TIMEOUT || status == EsFailureStatus.DOWN) {
                        log.warn("Task = {} Partition {}: " + "触发超时减速保护...", taskId, partitionId);
                        adjustRate(true);
                    }

                    if (callback == null || request.numberOfActions() == 0) {
                        return;
                    }
                    List<FailedItem> failedItems = request.requests().stream().
                            map(r -> FailedItem.of(r.id(), "网络连接错误")).collect(Collectors.toList());

                    Long lastDbId = getLastDbId(request);
                    BulkResultContext context = new BulkResultContext(taskId,
                            partitionId, lastDbId, new ArrayList<>(), failedItems,
                            failure.getMessage());
                    callback.handleBatchResult(context);
                } catch (Exception e) {
                    log.error("调用回调失败: ", e);
                } finally {
                    globalPermits.release(request.numberOfActions());
                }
            }
        };
        bulkProcessor = BulkProcessor.builder(bulkConsumer, listener)
                .setBulkActions(syncProperties.getBulkActions()) // 每 7500 个操作提交一次
                .setBulkSize(new ByteSizeValue(15, ByteSizeUnit.MB)) // 每 15MB 提交一次
                .setFlushInterval(TimeValue.timeValueSeconds(5)) // 每 5 秒强制提交一次
                .setConcurrentRequests(1) // 每个线程使用自己的 BulkProcessor，设置为 1 保证有序性和线程安全
                .build();
        processorMap.putIfAbsent(partitionId, bulkProcessor);
        return bulkProcessor;
    }

    @Nullable
    private static Long getLastDbId(BulkRequest request) {
        int size = request.requests().size();
        DocWriteRequest<?> lastReq = request.requests().get(size - 1);
        Long lastDbId = null;
        if (lastReq instanceof IndexRequest) {
            String sourceJson = ((IndexRequest) lastReq).source().utf8ToString();
            log.debug("解析 sourceJson = {}", sourceJson);
            JSONObject jsonObject = JSONUtil.parseObj(sourceJson);
            lastDbId = jsonObject.getLong("id");
        }
        return lastDbId;
    }

}
