package com.example.webfluxcalc.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.Data;


@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class ConfigJson {

        private String function1;
        private String function2;
        private int interval;

    }

