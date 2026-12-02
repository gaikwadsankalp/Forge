package com.forge.domain;

public record QueueStats(long ready, long running, long succeeded, long dead, Long oldestReadyAgeSeconds) {}
