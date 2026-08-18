# BAI 2: DOC HIEU & DO LOI - ENDPOINT STREAM "GIA SSE"

## 1. NGUYEN NHAN LOI COT LOI

Doan ma goc:
@GetMapping("/api/v1/ai/stream")
public Flux<String> getStreamResponse(@RequestParam String message) {
    return chatModel.stream(new Prompt(message))
            .map(response -> response.getResult().getOutput().getText());
}

### 1.1. Thieu cau hinh produces = MediaType.TEXT_EVENT_STREAM_VALUE
Khi khong khai bao produces, Spring WebFlux mac dinh su dung Content-Type: application/json.
Voi kieu application/json, WebFlux buoc phai gom (buffer) toan bo cac phan tu trong Flux thanh mot mang JSON day du [chunk1, chunk2, ...] roi moi gui ve client sau khi LLM hoan thanh toan bo cau tra loi (onComplete). Do do client phai cho toan bo 15-20 giay moi nhan duoc du lieu mot lan (blocking).

### 1.2. HTTP Client va Proxy buffering
Neu khong co header Content-Type: text/event-stream, browser va cac reverse proxy (Nginx, API Gateway) se bat che do dem du lieu (buffer 4KB-8KB). Cac token nho le tu LLM khong du lam day bo dem, khien chu khong the xuat hien dan dan theo thoi gian thuc.

### 1.3. Nguy co NullPointerException khi map du lieu
Cac chunk dac biet tu ChatModel (nhu chunk chua metadata, finish reason) co the tra ve response.getResult() hoac getOutput() la null. Goi truc tiep .getText() khong qua kiem tra an toan se gay loi NullPointerException lam dut gay luong stream.

---

## 2. GIAI TRINH KY THUAT CO CHE STREAM SSE CUA SPRING WEBFLUX

### 2.1. Nguyen ly hoat dong cua Server-Sent Events (SSE)
- SSE la giao thuc truyen du lieu mot chieu tu server ve client qua mot ket noi HTTP dai han (persistent connection).
- Header bat buoc:
  + Content-Type: text/event-stream; charset=UTF-8
  + Cache-Control: no-cache
  + Connection: keep-alive
  + Transfer-Encoding: chunked
- Dinh dang ban tin SSE:
  Moi thong diep duoc bat dau bang "data: <content>\n\n". Hai dau xuong dong "\n\n" danh dau su kien ket thuc va yeu cau client render ngay lap tuc.

### 2.2. Co che Non-blocking cua WebFlux
- Spring WebFlux su dung Reactive Streams (Project Reactor) tren nen tang Netty voi mo hinh Event Loop phi chan.
- Khi ChatModel phat sinh token moi, Flux se emit item va day truc tiep qua Netty Socket Channel ve client ma khong can cho toan bo payload hoan tat.

---

## 3. MA NGUON JAVA CONTROLLER HOAN CHINH SAU KHI SUA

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
