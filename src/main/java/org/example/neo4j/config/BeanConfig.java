package org.example.neo4j.config;

import org.neo4j.driver.Driver;
import org.springframework.ai.embedding.EmbeddingModel;
import org.springframework.ai.vectorstore.VectorStore;
import org.springframework.ai.vectorstore.neo4j.Neo4jVectorStore;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.neo4j.core.Neo4jClient;
import org.springframework.data.neo4j.core.convert.Neo4jConversions;

import java.util.List;

/**
 *
 * @author yeyu
 * @Date 2026/3/25
 *
 */
@Configuration
public class BeanConfig {
    @Bean
    public VectorStore qaVectorStore(Driver driver,
                                     EmbeddingModel embeddingModel) {

        return Neo4jVectorStore.builder(driver, embeddingModel)
                .indexName("qa_index")         // 🔥 对应 Neo4j 向量索引
                .label("QA")               // 🔥 节点标签
                .embeddingProperty("embedding")
                .textProperty("question")      // 🔥 embedding 用 question
                .initializeSchema(true)        // 自动建索引（推荐开发环境用）
                .build();
    }

    @Bean
    public VectorStore docVectorStore(Driver driver,
                                     EmbeddingModel embeddingModel) {

        return Neo4jVectorStore.builder(driver, embeddingModel)
                .indexName("doc_index")         // 🔥 对应 Neo4j 向量索引
                .label("DOC")               // 🔥 节点标签
                .embeddingProperty("embedding")
                .textProperty("content")      // 🔥 embedding 用 question
                .initializeSchema(true)        // 自动建索引（推荐开发环境用）
                .build();
    }
}
