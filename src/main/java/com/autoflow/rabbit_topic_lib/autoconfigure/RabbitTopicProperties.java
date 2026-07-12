package com.autoflow.rabbit_topic_lib.autoconfigure;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "rabbit.topic")
public class RabbitTopicProperties {

    private String host = "localhost";
    private int port = 5672;
    private String username = "guest";
    private String password = "guest";
    private int retryMaxAttempts = 3;
    private long retryInitialIntervalMs = 1_000;
    private double retryMultiplier = 2.0;
    private long retryMaxIntervalMs = 10_000;
    private int concurrentConsumers = 2;

    public String getHost() { return host; }
    public void setHost(String host) { this.host = host; }

    public int getPort() { return port; }
    public void setPort(int port) { this.port = port; }

    public String getUsername() { return username; }
    public void setUsername(String username) { this.username = username; }

    public String getPassword() { return password; }
    public void setPassword(String password) { this.password = password; }

    public int getRetryMaxAttempts() { return retryMaxAttempts; }
    public void setRetryMaxAttempts(int retryMaxAttempts) { this.retryMaxAttempts = retryMaxAttempts; }

    public long getRetryInitialIntervalMs() { return retryInitialIntervalMs; }
    public void setRetryInitialIntervalMs(long retryInitialIntervalMs) { this.retryInitialIntervalMs = retryInitialIntervalMs; }

    public double getRetryMultiplier() { return retryMultiplier; }
    public void setRetryMultiplier(double retryMultiplier) { this.retryMultiplier = retryMultiplier; }

    public long getRetryMaxIntervalMs() { return retryMaxIntervalMs; }
    public void setRetryMaxIntervalMs(long retryMaxIntervalMs) { this.retryMaxIntervalMs = retryMaxIntervalMs; }

    public int getConcurrentConsumers() { return concurrentConsumers; }
    public void setConcurrentConsumers(int concurrentConsumers) { this.concurrentConsumers = concurrentConsumers; }
}
