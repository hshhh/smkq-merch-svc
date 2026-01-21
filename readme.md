
# 商户数据同步至ElasticSearch技术文档

本文档基于Spring Boot 3.5.2 + MyBatis Plus + PostgreSQL + Elasticsearch的商户数据同步系统，结合千万级以上数据量的真实生产场景，系统性说明整体架构设计、核心代码实现思路、并发与分区模型、Elasticsearch Bulk写入机制、失败重试策略以及生产级优化与扩展方案。

## 一、系统建设背景

随着商户数据规模持续增长，传统基于数据库的模糊查询与多条件复杂检索逐渐成为系统性能瓶颈。为满足高并发、多条件、低延迟的检索需求，引入Elasticsearch作为搜索与分析引擎。本系统的目标是在保证数据一致性与可重跑性的前提下，高效、稳定地完成PostgreSQL中商户数据向Elasticsearch的同步。

## 二、系统总体架构
![img.png](img.png)
```
PostgreSQL
   │
   │（分页 / 游标 / 分区）
   ▼
SyncManagerService
   │
   ├─ 分区调度（Partition）
   │
   ├─ Worker 线程池
   │      │
   │      ├─ 批量构建 BulkRequest
   │      └─ 提交至 ES
   │
   ▼
BulkCallback（成功 / 失败 / 重试）
   │
   ▼
失败记录 & 重试策略
```

系统整体采用"数据库分区读取+ Worker并行处理+ Elasticsearch Bulk写入"的架构模型。同步过程中不依赖全局锁或长事务，通过游标分页和幂等写入保证在高并发场景下的稳定性。

核心链路为：PostgreSQL → 分区任务调度（SyncManagerService）→ Worker线程池 → BulkProcessorFactory → Elasticsearch Bulk API → 回调处理（BulkBatchCallback）。

系统主要组件包括：
- **SyncManagerService**：同步任务总控制器，负责创建任务、初始化分区、管理Worker
- **BulkProcessorFactory**：批量处理器工厂，管理ES批量写入资源与速率
- **PartitionWorker**：分区工作器，负责特定分区的数据同步
- **RetryWorker**：重试工作器，处理同步失败的数据
- **TaskStatusContext**：任务状态上下文，跟踪所有分区的完成状态
- **MerchDataService**：商户数据服务，提供数据库操作与任务管理功能

## 三、核心设计特点

### 1. 游标分页而非OFFSET分页
数据库读取阶段采用基于主键id的游标分页（id > lastId），避免OFFSET在大表场景下产生的全表扫描问题，显著降低数据库IO与响应时间。

```java
// 分区查询商户信息
List<MerchantShort> selectByPartitionAndPage(int partitions, int partitionIndex, int limit, long lastId);
```

### 2. Elasticsearch幂等写入设计
以业务唯一键`merch_no`作为Elasticsearch文档的`_id`，实现天然幂等。即使任务重复执行或发生重试，也不会产生重复数据，极大提升系统容错能力。

### 3. 分区 + Worker并行模型
同步任务在逻辑上被拆分为多个分区（基于`id`哈希取模），每个分区由独立的Worker线程处理。分区数量可通过配置灵活调整，充分利用多线程资源。

### 4. Bulk回调解耦
Bulk写入结果通过BulkBatchCallback统一回调接口进行处理，成功、失败、可重试数据在回调阶段统一归集，实现写入逻辑与结果处理逻辑的彻底解耦。

### 5. 断点续传机制
系统通过MerchSyncPartCheckpoint实体记录每个分区的处理进度（lastId），支持任务中断后从断点处继续执行，避免重复处理已同步数据。

### 6. 全链路背压（Backpressure Mechanism）
在生产者（DB 读取）与消费者（ES 写入）之间引入全局信号量（Semaphore），严格控制在途数据量，解决海量同步时的内存溢出风险。

## 四、Elasticsearch Bulk写入策略

系统采用Elasticsearch Bulk API进行批量写入，通过BulkProcessorFactory统一管理批量处理器：

1. **批量大小控制**：单批次大小建议控制在500~1000条之间，在写入吞吐与内存占用之间取得平衡
2. **刷新间隔**：全量同步期间建议关闭或延长refresh_interval，减少段合并开销
3. **并发控制**：通过信号量限制最大待处理文档数，防止内存溢出
4. **资源隔离**：每个分区使用独立的批量处理器，避免分区间相互影响

## 五、失败处理与重试机制

### 1. 错误分类与分析
通过EsErrorAnalyzer对失败原因进行分类，区分可重试错误（如网络抖动、超时）与不可重试错误（如Mapping冲突、非法字段）。

### 2. 重试策略
- **可重试错误**：自动添加到重试队列，由RetryWorker异步处理
- **不可重试错误**：记录失败原因并持久化到数据库，供人工排查

### 3. 重试服务
RetryWorker负责管理失败数据队列，支持配置最大重试次数、重试延迟与指数退避策略。

```java
// 重试工作器定期处理失败数据
public class RetryWorker implements Runnable {
    @Override
    public void run() {
        while (running) {
            List<MerchantFailDTO> batch = retryService.fetchRetryBatch();
            processRetryBatch(batch);
            Thread.sleep(sleepTime);
        }
    }
}
```

## 六、生产级优化与扩展方案

### 1. 性能优化

#### 数据库层面
- 使用分区查询减少单查询数据量
- 为`id`和`merch_no`等关键字段创建索引
- 配置合理的连接池参数，避免连接泄露

#### 应用层面
- 实现动态速率调整，避免压垮ES
- 使用信号量控制内存使用，防止OOM
- 合理配置线程池大小，避免过多线程竞争

#### Elasticsearch 层面
- 预创建索引与Mapping，避免动态映射
- 合理设置分片数（建议与节点数匹配）
- 关闭不必要的索引特性（如_source压缩）

### 2. 稳定性保障

- **资源隔离**：不同任务使用独立的线程池与批量处理器
- **状态监控**：实时记录同步进度与统计信息
- **优雅关闭**：服务关闭前确保所有批量请求完成
- **异常恢复**：支持断点续传与任务重跑

### 3. 扩展性设计

当前架构天然支持以下扩展方向：
- **增量同步**：基于update_time或binlog实现增量同步
- **失败补偿任务独立化**：将重试服务拆分为独立微服务
- **引入消息队列**：使用Kafka等实现异步解耦，提高系统吞吐量
- **多索引路由**：支持按业务需求路由到不同索引，实现数据隔离
- **灰度重建**：实现零停机索引重建, 支持按业务需求路由到不同索引, 实现数据隔离

## 七、系统配置与依赖

### 核心依赖
- Spring Boot 3.5.2
- MyBatis Plus 3.5.7
- PostgreSQL JDBC Driver
- Elasticsearch Client 8.x
- Guava（RateLimiter）
- Hutool（工具库）

### 主要配置项
```yaml
merchant:
  sync:
    batch-size: 100          # 批量处理大小
    retry:
      max-attempts: 5        # 最大重试次数
      delay: 30000           # 重试延迟(毫秒)
      exponential-backoff: true
    partition:
      count: 1               # 分区数量
      page-size: 1000        # 每页查询大小
    es:
      bulk-size: 500         # ES 批量请求大小
      refresh-interval: -1   # 刷新间隔
```

## 八、总结

该商户数据同步方案在设计上兼顾性能、稳定性与可维护性，已具备在千万级甚至亿级数据规模下稳定运行的能力。通过分区并行处理、动态速率调整、断点续传与智能重试等机制，确保了数据同步的高效性与可靠性。系统采用模块化设计，各组件职责清晰，具备良好的扩展性与可维护性，适合作为生产环境中PostgreSQL到Elasticsearch同步的通用解决方案。
        