package com.example.webfluxcalc.config;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;


@Slf4j
@Component
@RequiredArgsConstructor
public class ConfigLoader {


    private final ResourceLoader resourceLoader;
    private final AppConfig appConfig;
    private final ObjectMapper objectMapper;



    @PostConstruct
    public void loadConfig() throws IOException {
        Resource resourse = resourceLoader.getResource("classpath:config.json");
        if (resourse.exists()) {
            ConfigJson configJson = objectMapper.readValue(resourse.getInputStream(), ConfigJson.class);
            appConfig.setFunction1(configJson.getFunction1());
            appConfig.setFunction2(configJson.getFunction2());
            appConfig.setInterval(configJson.getInterval());

            log.info("Config loaded: function1='{}', function1='{}', interval={} ms ",
            appConfig.getFunction1(), appConfig.getFunction2(), appConfig.getInterval());

        }
    }
}


