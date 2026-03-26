package org.example.neo4j.service;

import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.document.Document;
import org.springframework.ai.vectorstore.SearchRequest;
import org.springframework.ai.vectorstore.VectorStore;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.*;
import java.util.stream.Collectors;

/**
 *
 * @author yeyu
 * @Date 2026/3/25
 *
 */
@Service
public class DocumentService {
    private final VectorStore vectorStore;
    private final ChatModel chatModel;
    private final VectorStore docVectorStore;
    private final VectorStore qaVectorStore;

    // 构造红注入
    public DocumentService( VectorStore vectorStore, ChatModel chatModel, VectorStore docVectorStore, VectorStore qaVectorStore) {
        this.docVectorStore = docVectorStore;
        this.qaVectorStore = qaVectorStore;
        this.vectorStore = vectorStore;
        this.chatModel = chatModel;
    }

    public Flux<String> askAi(String question) {
        // 1. 包装查 QA 的阻塞操作
        return Mono.fromCallable(() ->
                        qaVectorStore.similaritySearch(
                                SearchRequest.builder().query(question).topK(1).build()
                        )
                )
                .subscribeOn(Schedulers.boundedElastic())
                .flatMapMany(qaResults -> {
                    // 1. 如果命中高置信度 QA
                    if (!qaResults.isEmpty() && isHighConfidence(qaResults.get(0))) {
                        // 明确指定返回 Flux<String>
                        return getAnswer(qaResults.get(0));
                    }

                    // 2. 没命中则继续查文档并调用 LLM
                    return Mono.fromCallable(() ->
                                    docVectorStore.similaritySearch(
                                            SearchRequest.builder().query(question).topK(3).build()
                                    )
                            )
                            .subscribeOn(Schedulers.boundedElastic())
                            .flatMapMany(docs -> {
                                Flux<String> answerFlux = generateByLLM(question, docs).publish().autoConnect(2);

                                // 异步学习逻辑
                                answerFlux
                                        .collectList()
                                        .map(list -> String.join("", list))
                                        .subscribeOn(Schedulers.boundedElastic())
                                        .subscribe(fullAnswer -> asyncLearn(question, fullAnswer, qaResults));

                                return answerFlux;
                            });
                });
    }

    public boolean isHighConfidence(Document doc) {

        if (doc == null) {
            return false;
        }

        // 1️⃣ 相似度阈值（核心）
        double score = doc.getScore();
        if (score < 0.8) {
            return false;
        }

        // 2️⃣ 状态必须是已审核
        String status = (String) doc.getMetadata().get("status");
        if (!"APPROVED".equals(status)) {
            return false;
        }

        // 3️⃣ answer不能为空
        String answer = (String) doc.getMetadata().get("answer");
        if (answer == null || answer.isBlank()) {
            return false;
        }

        return true;
    }

    public Flux<String> getAnswer(Document doc) {
        return Flux.just((String)doc.getMetadata().get("answer")).publish().autoConnect(2);
    }


    public Flux<String> generateByLLM(String question, List<Document> docs) {

        // 1. 拼接上下文
        String context = docs.stream()
                .map(Document::getText)
                .collect(Collectors.joining("\n"));

        // 2. 构建 Prompt
        String prompt = """
        请基于以下内容回答问题：

        %s

        问题：%s
        """.formatted(context, question);

        // 3. 调用 LLM
       return chatModel.stream(prompt);
    }

    @Async
    public void asyncLearn(String question, String answer, List<Document> qaResults) {
        // 1. 判断是否值得学习
        if (!shouldLearn(question, answer, qaResults)) {
            return;
        }

        // 2. 转换成响应式链条
        isDuplicate(question)
                .filter(duplicate -> !duplicate) // 只有“不是重复”时（false），流才会继续往下走
                .publishOn(Schedulers.boundedElastic()) // 切换到弹性线程池，因为下面的 add 是阻塞操作
                .doOnNext(ignored -> {
                    // 3. 执行入库逻辑
                    Document doc = new Document(
                            question,
                            Map.of(
                                    "answer", answer,
                                    "status", "PENDING",
                                    "source", "auto"
                            )
                    );
                    qaVectorStore.add(List.of(doc));
                })
                .subscribe(); // 必须要有一个 subscribe，流才会真正开始执行
    }

    private boolean shouldLearn(String question, String answer, List<Document> qaResults) {

        // 1. 已经有类似问题 → 不学习
        if (!qaResults.isEmpty() && similarity(qaResults.get(0)) > 0.9) {
            return false;
        }

        // 2. 过滤垃圾问题
        if (isGarbage(question)) {
            return false;
        }

        // 3. 过滤低质量回答
        if (answer.length() < 20) {
            return false;
        }

        return true;
    }

    private double similarity(Document document) {
        if (document == null) {
            return 0;
        }
        return document.getScore() != null ? document.getScore() : 0;
    }

    private boolean isGarbage(String question) {
        return question.contains("你好")
                || question.contains("在吗")
                || question.length() < 5;
    }

    private Mono<Boolean> isDuplicate(String question) {

       return Mono.fromCallable(() ->
                        vectorStore.similaritySearch(
                                SearchRequest.builder().query(question).topK(1).build()
                        )
                )
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(docs -> {
                    if (docs.isEmpty()) {
                        return Mono.just(false);
                    }
                    return Mono.just(similarity(docs.get(0)) > 0.9);
                });
    }
}
