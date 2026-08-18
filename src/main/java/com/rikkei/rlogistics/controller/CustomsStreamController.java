package com.rikkei.rlogistics.controller;

import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;

import java.util.Optional;

@RestController
@RequestMapping("/api/v1/ai")
@CrossOrigin(origins = "*")
public class CustomsStreamController {

    private final ChatModel chatModel;

    public CustomsStreamController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> getStreamResponse(@RequestParam(name = "message", defaultValue = "") String message) {
        if (!StringUtils.hasText(message)) {
            return Flux.just(ServerSentEvent.<String>builder()
                    .event("error")
                    .data("Message must not be empty")
                    .build());
        }

        Prompt prompt = new Prompt(message);

        return chatModel.stream(prompt)
                .map(chatResponse -> Optional.ofNullable(chatResponse.getResult())
                        .map(result -> result.getOutput().getText())
                        .orElse(""))
                .filter(StringUtils::hasText)
                .map(chunk -> ServerSentEvent.<String>builder()
                        .event("message")
                        .data(chunk)
                        .build())
                .onErrorResume(throwable -> Flux.just(ServerSentEvent.<String>builder()
                        .event("error")
                        .data("Error: " + throwable.getMessage())
                        .build()))
                .concatWith(Flux.just(ServerSentEvent.<String>builder()
                        .event("complete")
                        .data("[DONE]")
                        .build()));
    }
}
