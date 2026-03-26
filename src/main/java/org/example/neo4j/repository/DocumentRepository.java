package org.example.neo4j.repository;

import org.example.neo4j.entity.DocumentEntity;
import org.springframework.data.neo4j.repository.Neo4jRepository;
import org.springframework.data.neo4j.repository.query.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;

/**
 *
 * @author yeyu
 * @Date 2026/3/25
 *
 */
@Repository
public interface DocumentRepository extends Neo4jRepository<DocumentEntity, String> {
    // 1. 标准查询：根据内容查找（自动生成）
    List<DocumentEntity> findByContentContaining(String keyword);

    // 2. 向量检索：使用原生 Cypher 语句调用向量索引
    // 这里的 'vector_index_name' 必须是你事先在 Neo4j 中手动创建好的索引名
    @Query("CALL db.index.vector.queryNodes('document_embeddings', $topK, $queryVector) " +
            "YIELD node, score " +
            "RETURN node")
    List<DocumentEntity> findSimilarDocuments(@Param("queryVector") double[] queryVector,@Param("topK") int topK);
}
