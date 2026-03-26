package org.example.neo4j.controller;

import jakarta.annotation.Resource;
import org.example.neo4j.service.DocumentService;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 *
 * @author yeyu
 * @Date 2026/3/26
 *
 */
@RestController
public class AiController {
    @Resource
    private DocumentService documentService;

    @GetMapping(value = "/chat", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> chat(@RequestParam String question){
        return documentService.askAi(question);
    }
}
