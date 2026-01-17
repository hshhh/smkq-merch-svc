package com.cpit.batch.service.business.es.callback;

import com.cpit.batch.service.business.es.domain.dto.BulkResultContext;

/**
 * 批量处理回调接口，用于批量操作后完成后处理结果
 * @author huangshihao
 */
public interface BulkBatchCallback {

    /**
     * 批量处理操作结果
     * @param context 批量处理上下文，包含任务ID、分区ID、最后处理的数据库ID、成功和失败列表等信息
     */
    void handleBatchResult(BulkResultContext context);
}
