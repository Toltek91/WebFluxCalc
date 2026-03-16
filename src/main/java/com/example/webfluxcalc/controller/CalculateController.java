package com.example.webfluxcalc.controller;

import com.example.webfluxcalc.service.CalculateService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class CalculateController {
    private final CalculateService calculateService;

    @GetMapping(value = "/calculate", produces = MediaType.TEXT_PLAIN_VALUE)
    public Flux<String> calculate(@RequestParam int count,
                                  @RequestParam(defaultValue = " false") boolean ordered){
        return calculateService.calculate(count, ordered)
                .map(line-> line+ "\n");
    }
}
