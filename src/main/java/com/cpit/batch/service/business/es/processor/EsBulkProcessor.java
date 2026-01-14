package com.cpit.batch.service.business.es.processor;

import cn.hutool.core.collection.CollectionUtil;
import com.cpit.batch.service.business.es.callback.RetryCallBack;
import com.cpit.batch.service.business.es.callback.SuccessCallBack;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkProcessor;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
//import org.elasticsearch.common.unit.TimeValue;
import org.elasticsearch.core.TimeValue;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

@Slf4j
public class EsBulkProcessor {

    public static BulkProcessor createBulkProcessor(RestHighLevelClient client,
                                                    RetryCallBack retryCallBack,
                                                    SuccessCallBack successCallBack) {

        BiConsumer<BulkRequest, ActionListener<BulkResponse>> bulkConsumer = (request, listener) -> {
            client.bulkAsync(request, RequestOptions.DEFAULT, listener);
        };

        BulkProcessor.Listener listener = new BulkProcessor.Listener() {
            @Override
            public void beforeBulk(long executionId, BulkRequest bulkRequest) {

            }

            @Override
            public void afterBulk(long executionId, BulkRequest request,
                                  BulkResponse response) {
                if (response.hasFailures()) {
                    log.error("Bulk submission failed: ID={} failure , message = {}",
                            executionId, response.buildFailureMessage());
                }
                List<String> failDocIdList = Arrays.stream(response.getItems()).filter(BulkItemResponse::isFailed).
                        map(BulkItemResponse::getId).collect(Collectors.toList());

                if (CollectionUtil.isNotEmpty(failDocIdList)) {
                    log.info("提交失败，重新发送 doc's size = {}", failDocIdList.size());
                    try {
                        retryCallBack.onRetry(failDocIdList, "提交失败：" + response.buildFailureMessage());
                    } catch (Exception e) {
                        log.error("调用retryCallBack失败", e);
                    }
                }

                List<String> sucessdocIdList = Arrays.stream(response.getItems()).filter(resp -> !resp.isFailed()).
                        map(BulkItemResponse::getId).collect(Collectors.toList());
                log.info("executionId = {} size = {} 提交成功", executionId, sucessdocIdList.size());
                if (successCallBack != null) {
                    try {
                        successCallBack.onSuccess(sucessdocIdList);
                    } catch (Exception e) {
                        log.error("调用successCallBack失败", e);
                    }
                }
            }

            @Override
            public void afterBulk(long executionId, BulkRequest request, Throwable failure) {
                log.error("Bulk submission failed due to transport error: ID={}",
                        executionId, failure);
                List<String> docIdList = request.requests().stream().
                        map(DocWriteRequest::id).collect(Collectors.toList());
                log.info("网络连接错误，重新发送 doc's size = {}", docIdList.size());
                retryCallBack.onRetry(docIdList, "网络连接错误: " + failure.getMessage());
            }
        };

        return BulkProcessor.builder(bulkConsumer, listener)
                .setBulkActions(7500) // 每 7500 个操作提交一次
                .setBulkSize(new ByteSizeValue(15, ByteSizeUnit.MB)) // 每 15MB 提交一次
                .setFlushInterval(TimeValue.timeValueSeconds(5)) // 每 5 秒强制提交一次
                .setConcurrentRequests(1) // 每个线程使用自己的 BulkProcessor，设置为 1 保证有序性和线程安全
                .build();
    }
}
