package com.cpit.batch.service.business.es.service;

import com.baomidou.mybatisplus.extension.service.IService;
import com.cpit.batch.service.business.es.entity.MerchSyncTask;
import com.cpit.batch.service.business.es.entity.MerchantShort;
import org.apache.ibatis.annotations.Param;

import java.util.List;

public interface MerchDataService extends IService<MerchantShort> {

    /**
     * 分区查询商户信息
     * @param partitions   分区总数
     * @param partitionIndex 当前分区
     * @param limit  限制返回数量
     * @param lastId 游标
     * @return
     */
    List<MerchantShort> selectByPartitionAndPage( int partitions,  int partitionIndex,
                                                 int limit,  long lastId);


    /**
     * 初始化分区数据
     * @param taskId  任务id
     * @param partitionIndex 当前分区
     * @param lastId 断点
     */
    void initPartitionIfAbsent(long taskId, int partitionIndex, long lastId);

    /**
     * 查询断点
     * @param taskId 任务id
     * @param partitionIndex 当前分区
     * @return
     */
    Long queryLastId(long taskId, int partitionIndex);

    /**
     * 更新断点
     * @param taskId 任务id
     * @param partitionIndex 当前分区
     * @param lastId 断点
     */
    void updatePartitionCheckpoint(long taskId, int partitionIndex, long lastId);


    MerchSyncTask saveTask(MerchSyncTask merchSyncTask);

    MerchSyncTask updateTask(MerchSyncTask merchSyncTask);

    MerchSyncTask queryOneTask(long taskId);

    Long queryMerchInfoTotal();

    Long queryRetryTotal();

    Long queryRetryCount(String indexName, int retryStatus);
}
