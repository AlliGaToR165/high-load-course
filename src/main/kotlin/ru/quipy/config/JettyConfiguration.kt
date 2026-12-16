package ru.quipy.config

import org.eclipse.jetty.http2.server.HTTP2CServerConnectionFactory
import org.eclipse.jetty.server.ServerConnector
import org.springframework.boot.web.embedded.jetty.JettyServerCustomizer
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

@Configuration(proxyBeanMethods = false)
class JettyConfiguration {
    @Bean
    fun configureConnectors() = JettyServerCustomizer { server ->
        server.connectors.filterIsInstance<ServerConnector>().forEach { connector ->
            // Before h2c negotiation a burst needs TCP connections, afterwards it needs streams.
            connector.acceptQueueSize = 1_024
            connector.getConnectionFactory(HTTP2CServerConnectionFactory::class.java)?.maxConcurrentStreams = 2_048
        }
    }
}
