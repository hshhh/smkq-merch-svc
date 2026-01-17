package com.cpit.batch.service.business.es.util;

import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import co.elastic.clients.elasticsearch._types.HealthStatus;
import co.elastic.clients.elasticsearch.cluster.HealthResponse;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.client.RequestOptions;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.elasticsearch.client.elc.ElasticsearchTemplate;
import org.springframework.data.elasticsearch.client.elc.NativeQuery;
import org.springframework.data.elasticsearch.core.IndexInformation;
import org.springframework.data.elasticsearch.core.IndexOperations;
import org.springframework.data.elasticsearch.core.document.Document;
import org.springframework.data.elasticsearch.core.index.AliasAction;
import org.springframework.data.elasticsearch.core.index.AliasActionParameters;
import org.springframework.data.elasticsearch.core.index.AliasActions;
import org.springframework.data.elasticsearch.core.index.AliasData;
import org.springframework.data.elasticsearch.core.mapping.IndexCoordinates;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * @author huangshihao
 */
@Component
@Slf4j
public class IndexUtil {

   
    @Autowired
    private ElasticsearchTemplate elasticsearchTemplate;

    public <T> boolean createIndexWithCustomName(Class<T> clazz, String customIndexName,
                                                 int shards, int replicas) {

        IndexCoordinates indexCoordinates = IndexCoordinates.of(customIndexName);
        IndexOperations indexOps = elasticsearchTemplate.indexOps(indexCoordinates);

        if (indexOps.exists()) {
            return false;
        }
        // 构建 Settings
        Map<String, Object> settings = new HashMap<>();
        settings.put("index.number_of_shards", shards);
        settings.put("index.number_of_replicas", replicas);

        boolean created = indexOps.create(Document.from(settings));

        if (created) {
            Document mapping = indexOps.createMapping(clazz);
            return indexOps.putMapping(mapping);
        }
        return false;
    }

    /**
     * 创建别名：将一个别名添加到指定的索引
     *
     * @param indexName 目标索引名
     * @param aliasName 别名名称
     * @return
     */
    public boolean addAlias(String indexName, String aliasName) {
        log.info("Adding alias [{}] to index [{}]", aliasName, indexName);

        // 构建AliasAction: 添加操作
        AliasAction addAction = new AliasAction.Add(
                AliasActionParameters.builder()
                        .withIndices(indexName)
                        .withAliases(aliasName)
                        .build()
        );

        AliasActions aliasActions = new AliasActions(addAction);

        return elasticsearchTemplate.indexOps(IndexCoordinates.of(indexName)).alias(aliasActions);
    }


    /**
     * 将别名指向唯一的索引
     * @param aliasName
     * @param newIndexName
     * @return
     */
    public boolean forceSingleAlias(String aliasName, String newIndexName) {
        IndexOperations indexOps = elasticsearchTemplate.indexOps(IndexCoordinates.of(newIndexName));

        // Check if there's an index with the same name as the alias
        // We need to be careful not to delete if it's already an alias

        IndexOperations aliasOps = elasticsearchTemplate.indexOps(IndexCoordinates.of(aliasName));

        if (aliasOps.exists()) {
          List<IndexInformation> informationList = aliasOps.getInformation();
          boolean isConcreteIndex = informationList.stream()
                  .anyMatch(info -> info.getName().equals(aliasName));
            if (isConcreteIndex) {
                log.warn("[{}] 是实体索引，需删除", aliasName);
                aliasOps.delete();
            } else {
                log.info("[{}] 是别名，安全", aliasName);
            }
        }

        AliasActions aliasActions = new AliasActions();

        // First remove the alias from all indices (handles case where it's already an alias)
        aliasActions.add(new AliasAction.Remove(
                AliasActionParameters.builder()
                        .withIndices("*")
                        .withAliases(aliasName)
                        .build()
        ));

        // Then add the alias to the new index
        aliasActions.add(new AliasAction.Add(
                AliasActionParameters.builder()
                        .withIndices(newIndexName)
                        .withAliases(aliasName)
                        .build()
        ));

        return indexOps.alias(aliasActions);
    }

    /**
     * 零停机原子切换：将别名从旧索引切换到新索引
     *
     * @param oldIndex  旧索引名称
     * @param newIndex  新索引名称
     * @param aliasName 应用程序使用的别名名称
     * @return
     */
    public boolean atomicSwitchAlias(String oldIndex, String newIndex, String aliasName) {
        log.info("Performing ATOMIC switch: {} -> {}", oldIndex, newIndex);

        // 构建移除旧索引别名的操作
        AliasAction removeAction = new AliasAction.Remove(
                AliasActionParameters.builder()
                        .withIndices(oldIndex)
                        .withAliases(aliasName)
                        .build()
        );

        // 构建添加新索引别名的操作
        AliasAction addAction = new AliasAction.Add(
                AliasActionParameters.builder()
                        .withIndices(newIndex)
                        .withAliases(aliasName)
                        .build()
        );

        // 将 REMOVE 和 ADD 封装进一个 AliasActions对象
        // 作为一个原子化操作执行
        AliasActions aliasActions = new AliasActions(removeAction, addAction);

        // 执行原子切换，注意：indexOps 方法的参数只是为了获取 IndexOperations 对象
        return elasticsearchTemplate.indexOps(IndexCoordinates.of(oldIndex)).alias(aliasActions);
    }

    /**
     * 删除别名：从指定的索引上移除别名
     *
     * @param indexName 索引名称
     * @param aliasName 别名名称
     * @return 操作是否成功
     */
    public boolean removeAlias(String indexName, String aliasName) {
        log.info("Removing alias [{}] from index [{}]", aliasName, indexName);

        //  构建 AliasAction：移除操作
        AliasAction removeAction = new AliasAction.Remove(
                AliasActionParameters.builder()
                        .withIndices(indexName)
                        .withAliases(aliasName)
                        .build()
        );

        // 封装为 AliasActions
        AliasActions aliasActions = new AliasActions(removeAction);

        // 执行操作
        return this.elasticsearchTemplate.indexOps(IndexCoordinates.of(indexName)).alias(aliasActions);
    }


    public Set<String> getIndicesByAlias(String aliasName) {
        IndexOperations indexOps = elasticsearchTemplate.indexOps(IndexCoordinates.of(aliasName));

        Map<String, Set<AliasData>> aliases = indexOps.getAliases(aliasName);

        Set<String> indexNames =  aliases.keySet();

        log.info("获取别名[{}]对应的索引: {}", aliasName, indexNames);
        return indexNames;
    }

    /**
     * 获取索引的所有文档数
     * @param indexName
     * @return
     */
    public long getAllCount(String indexName) {
        NativeQuery countQuery = NativeQuery.builder()
                .withQuery(q -> q.matchAll(m -> m))
                .build();
        return this.elasticsearchTemplate
                .count(countQuery, IndexCoordinates.of(indexName));
    }


    /**
     * 关闭副本和刷新
     *
     * @param indexName 索引名
     */
    public void closeReplicaAndRefresh(String indexName) {
        updateSettings(indexName, "-1", 0);
    }

    /**
     * 恢复副本和刷新
     *
     * @param indexName 索引
     * @param replicas
     */
    public void restoreReplicaAndRefresh(String indexName, int replicas) {
        // 恢复设置
        updateSettings(indexName, "1s", replicas);

        // 强制合并
        // forceMerge(indexName);
    }

    /**
     * 等待索引就绪（Green 或 Yellow 状态）
     * @param indexName
     * @return
     */
    public boolean checkIndexHealth(String indexName) {
        return elasticsearchTemplate.execute(client -> {
            try {
                HealthResponse healthResponse = client.cluster().health(h -> h
                        .index(indexName)
                        .timeout(t -> t.time("300s"))
                        .waitForStatus(HealthStatus.Yellow)
                );
                log.info("索引 [{}] 健康检查状态: {}", indexName, healthResponse.status());
                return !healthResponse.timedOut();
            } catch (Exception e) {
               log.error("检查索引健康度异常", e);
               return false;
            }
        });
    }


    /**
     * 刷新索引
     * @param indexName
     */
    public void refreshIndex(String indexName) {
        elasticsearchTemplate.indexOps(IndexCoordinates.of(indexName)).refresh();
    }

    private void forceMerge(String indexName) {
       this.elasticsearchTemplate.execute(client ->
               client.indices().forcemerge(f -> f
               .index(indexName)
               .maxNumSegments(1L)
               .flush(true)
       ));
    }


    private void updateSettings(String indexName, String interval, int replicas) {
        elasticsearchTemplate.execute(client ->
                // 使用 Lambda 链式调用
                client.indices().putSettings(p -> p
                .index(indexName)
                .settings(s -> s
                        .refreshInterval(i -> i.time(interval))
                        .numberOfReplicas(String.valueOf(replicas))
                )
        ));
    }

}
