package ru.quipy.config

import org.eclipse.jetty.server.ServerConnector
import org.springframework.boot.web.embedded.jetty.JettyServerCustomizer
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

@Configuration(proxyBeanMethods = false)
class JettyConfiguration {
    @Bean
    fun connectionBacklog() = JettyServerCustomizer { server ->
        // Allow one burst of new connections before keep-alive takes over.
        server.connectors.filterIsInstance<ServerConnector>().forEach { it.acceptQueueSize = 1_024 }
    }
}
