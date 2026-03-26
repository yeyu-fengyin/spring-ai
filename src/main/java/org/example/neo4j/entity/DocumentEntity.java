package org.example.neo4j.entity;

import lombok.Data;
import org.springframework.data.neo4j.core.schema.Id;
import org.springframework.data.neo4j.core.schema.Node;
import org.springframework.data.neo4j.core.schema.Property;

import java.util.List;

/**
 *
 * @author yeyu
 * @Date 2026/3/25
 *
 */
@Node("Document")
@Data
public class DocumentEntity {
    @Id
    private String id;

    private String content;

    @Property("embedding") // 对应数据库中存储向量的属性名
    private double[] embedding;
}
