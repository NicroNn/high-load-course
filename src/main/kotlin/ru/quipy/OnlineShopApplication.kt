package ru.quipy

import org.eclipse.jetty.server.ServerConnector
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.boot.web.embedded.jetty.JettyServerCustomizer
import org.springframework.context.annotation.Bean
import ru.quipy.common.utils.NamedThreadFactory
import java.util.concurrent.Executors


@SpringBootApplication
class OnlineShopApplication {
    val log: Logger = LoggerFactory.getLogger(OnlineShopApplication::class.java)

    @Bean
    fun jettyAcceptQueue() = JettyServerCustomizer { server ->
        // Bombardier can open the first 1,000 connections in a single burst.
        server.connectors.filterIsInstance<ServerConnector>().forEach { it.acceptQueueSize = 4096 }
    }

    companion object {
        val appExecutor = Executors.newFixedThreadPool(64, NamedThreadFactory("main-app-executor"))
    }
}

fun main(args: Array<String>) {
    runApplication<OnlineShopApplication>(*args)
}
