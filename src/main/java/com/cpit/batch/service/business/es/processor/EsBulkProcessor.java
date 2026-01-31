package com.cpit.batch.service.business.es.processor;

import cn.hutool.core.collection.CollectionUtil;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._helpers.bulk.BulkIngester;
import co.elastic.clients.elasticsearch._helpers.bulk.BulkListener;
import co.elastic.clients.elasticsearch.core.BulkRequest;
import co.elastic.clients.elasticsearch.core.BulkResponse;
import co.elastic.clients.elasticsearch.core.bulk.BulkResponseItem;
import com.cpit.batch.service.business.es.callback.RetryCallBack;
import com.cpit.batch.service.business.es.callback.SuccessCallBack;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * ES 批量处理器
 * @author huangshihao
 */
@Slf4j
public class EsBulkProcessor {

    public static <TContext> BulkIngester<TContext> createBulkProcessor(ElasticsearchClient client,
                                                          RetryCallBack retryCallBack,
                                                          SuccessCallBack successCallBack) {
        BulkListener<TContext> listener = new BulkListener<>() {
            @Override
            public void beforeBulk(long executionId,
                                   BulkRequest bulkRequest,
                                   List<TContext> list) {
                // 开始批量发送的逻辑
            }

            @Override
            public void afterBulk(long executionId,
                                  BulkRequest request,
                                  List<TContext> list,
                                  BulkResponse response) {
                List<BulkResponseItem> failedItems = response.items().stream().filter(item -> item.error() != null)
                        .toList();

                if (CollectionUtil.isNotEmpty(failedItems)) {
                   List<String> failDocIdList = failedItems.stream()
                            .map(BulkResponseItem::id)
                            .toList();
                   log.error("提交部分失败，准备重试 size = {}", failDocIdList.size());
                    try {
                        retryCallBack.onRetry(failDocIdList, "提交部分失败...");
                    } catch (Exception e) {
                        log.error("调用 retryCallBack 失败", e);
                    }
                }

                List<String> successDocIdList = response.items().stream()
                        .filter(item -> item.error() == null)
                        .map(BulkResponseItem::id)
                        .toList();

                log.info("executionId = {} size = {}", executionId, successDocIdList.size());

                if (successCallBack != null && !successDocIdList.isEmpty()) {
                    try {
                        successCallBack.onSuccess(successDocIdList);
                    } catch (Exception e) {
                        log.error("调用 successCallBack 失败", e);
                    }
                }
            }

            @Override
            public void afterBulk(long executionId, BulkRequest request, List<TContext> list, Throwable failure) {
                log.error("Bulk submission failed due to transport error: ID = {}", executionId, failure);
                List<String> docIdList = request.operations().stream()
                        .map(op -> {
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
                        }).filter(Objects::nonNull)
                        .toList();
                log.info("网络连接错误，重新发送 doc's size = {}", docIdList.size());

                try {
                    retryCallBack.onRetry(docIdList, "网络连接错误：" + failure.getMessage());
                } catch (Exception e) {
                    log.error("调用 retryCallBack失败", e);
                }
            }
        };

        return BulkIngester.of(b ->
                        b.client(client)
                        .listener(listener)
                         // 每 7500 个操作提交一次
                        .maxOperations(1000)
                         // 每 10MB 提交一次
                        .maxSize(10 * 1024 * 1024)
                         // 16 个并发
                        .maxConcurrentRequests(16)
                         // 每5秒强制提交一次
                        .flushInterval(5, TimeUnit.SECONDS));
    }
}
