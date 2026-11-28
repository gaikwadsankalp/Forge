package com.forge;

import com.forge.config.ForgeProperties;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
@EnableConfigurationProperties(ForgeProperties.class)
public class ForgeApplication {
    public static void main(String[] args) {
        SpringApplication.run(ForgeApplication.class, args);
    }

    @Bean
    @ConfigurationProperties("spring.datasource.hikari")
    HikariDataSource dataSource(DataSourceProperties database, ForgeProperties forge) {
        var pool = database.initializeDataSourceBuilder().type(HikariDataSource.class).build();
        pool.setMaximumPoolSize(Math.addExact(forge.worker().concurrency(), 4));
        return pool;
    }
}
