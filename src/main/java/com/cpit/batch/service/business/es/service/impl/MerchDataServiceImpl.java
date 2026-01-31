package com.cpit.batch.service.business.es.service.impl;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.cpit.batch.service.business.es.entity.MerchSyncPartCheckpoint;
import com.cpit.batch.service.business.es.entity.MerchSyncTask;
import com.cpit.batch.service.business.es.entity.MerchantShort;
import com.cpit.batch.service.business.es.mapper.MerchDataRepository;
import com.cpit.batch.service.business.es.mapper.MerchSyncPartCheckpointRepository;
import com.cpit.batch.service.business.es.mapper.MerchSyncTaskRepository;
import com.cpit.batch.service.business.es.service.MerchDataService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;

@Service
@Slf4j
public class MerchDataServiceImpl extends ServiceImpl<MerchDataRepository, MerchantShort> implements MerchDataService {

    @Autowired
    private MerchDataRepository merchDataRepository;

    @Autowired
    private MerchSyncTaskRepository merchSyncTaskRepository;

    @Autowired
    private MerchSyncPartCheckpointRepository merchSyncPartCheckpointRepository;

    /**
     * 分区查询商户信息
     *
     * @param partitions     分区总数
     * @param partitionIndex 当前分区
     * @param limit          限制返回数量
     * @param lastId         游标
     * @return
     */
    @Override
    public List<MerchantShort> selectByPartitionAndPage(int partitions, int partitionIndex, int limit, long lastId) {
        return this.merchDataRepository.selectByPartitionAndPage(partitions, partitionIndex, limit, lastId);
    }

    /**
     * 初始化分区数据
     *
     * @param taskId         任务id
     * @param partitionIndex 当前分区
     * @param lastId         断点
     */
    @Override
    @Transactional(rollbackFor = Exception.class)
    public void initPartitionIfAbsent(long taskId, int partitionIndex, long lastId) {
        QueryWrapper<MerchSyncPartCheckpoint> queryWrapper =  new QueryWrapper<>();
        queryWrapper.eq(MerchSyncPartCheckpoint.F_SQL_TASK_ID, taskId).
            eq(MerchSyncPartCheckpoint.F_SQL_PARTITION_ID, partitionIndex);
       List<MerchSyncPartCheckpoint> list = this.merchSyncPartCheckpointRepository.selectList(queryWrapper);
       if (list != null && !list.isEmpty()) {
           log.info("taskId = {} partitionId = {} 已存在，无需初始化", taskId, partitionIndex);
           return;
       }
       MerchSyncPartCheckpoint checkpoint = new MerchSyncPartCheckpoint();
       checkpoint.setTaskId(taskId);
       checkpoint.setPartitionId(partitionIndex);
       checkpoint.setLastId(lastId);
       // 初始化成功和失败数量
       checkpoint.setSuccessRecords(0L);
       checkpoint.setFailRecords(0L);
       checkpoint.setCreateTime(LocalDateTime.now());
       checkpoint.setCreateTime(LocalDateTime.now());
       this.merchSyncPartCheckpointRepository.insert(checkpoint);
    }

    /**
     * 查询断点
     *
     * @param taskId         任务id
     * @param partitionIndex 当前分区
     * @return
     */
    @Override
    public Long queryLastId(long taskId, int partitionIndex) {
        Long lastId = this.merchSyncPartCheckpointRepository.selectLastId(taskId, partitionIndex);
        if (lastId == null) {
            log.error("无法查询到taskId = {} 分区 = {} 对应的lastId", taskId, partitionIndex);
            throw new RuntimeException("查询对应的lastId为空");
        }
        return lastId;
    }

    /**
     * 更新断点
     *
     * @param taskId         任务id
     * @param partitionIndex 当前分区
     * @param lastId         断点
     */
    @Override
    @Transactional(rollbackFor = Exception.class, propagation = Propagation.REQUIRES_NEW)
    public void updatePartitionCheckpoint(long taskId, int partitionIndex, long lastId) {
        merchSyncPartCheckpointRepository.updateCheckpoint(taskId, partitionIndex, lastId);
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public MerchSyncTask saveTask(MerchSyncTask merchSyncTask) {
        this.merchSyncTaskRepository.insert(merchSyncTask);
        return merchSyncTask;
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public MerchSyncTask updateTask(MerchSyncTask merchSyncTask) {
        if (merchSyncTask.getTaskId() == null) {
            throw new RuntimeException("主键不能为空!");
        }
        this.merchSyncTaskRepository.updateById(merchSyncTask);
        return merchSyncTask;
    }

    @Override
    public MerchSyncTask queryOneTask(long taskId) {
        return this.merchSyncTaskRepository.selectById(taskId);
    }

    @Override
    public Long queryMerchInfoTotal() {
        return this.merchSyncTaskRepository.countMerchData();
    }

    @Override
    public Long queryRetryTotal() {
        return this.merchSyncTaskRepository.countRetry();
    }

    @Override
    public Long queryRetryCount(String indexName, int retryStatus) {
        return this.merchSyncTaskRepository.queryRetryCount(indexName, retryStatus);
    }
}
