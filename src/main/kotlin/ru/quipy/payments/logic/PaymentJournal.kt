package ru.quipy.payments.logic

import jakarta.annotation.PreDestroy
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import org.springframework.stereotype.Service
import ru.quipy.core.AggregateRegistry
import ru.quipy.core.EventSourcingProperties
import ru.quipy.core.EventSourcingService
import ru.quipy.database.EventStore
import ru.quipy.domain.Event
import ru.quipy.domain.EventRecord
import ru.quipy.mapper.EventMapper
import ru.quipy.payments.api.PaymentAggregate
import java.util.UUID

/** A payment has one owner from creation through the last retry. Only its committed events are replayed. */
@Service
class PaymentJournal(
    private val store: EventStore,
    private val registry: AggregateRegistry,
    private val mapper: EventMapper,
    private val properties: EventSourcingProperties,
) : AutoCloseable {
    private data class Append(val table: String, val record: EventRecord, val committed: CompletableDeferred<Unit>)
    private val pending = Channel<Append>(capacity = 512)
    private val writer = CoroutineScope(Dispatchers.IO + CoroutineName("payment-writer")).launch {
        for (first in pending) {
            val batch = mutableListOf(first)
            // While PostgreSQL commits one batch, the next one accumulates in the bounded channel.
            while (batch.size < 256) batch.add(pending.tryReceive().getOrNull() ?: break)
            try {
                store.insertEventRecords(first.table, batch.map { it.record })
                batch.forEach { it.committed.complete(Unit) }
            } catch (e: Exception) {
                batch.forEach { it.committed.completeExceptionally(e) }
            }
        }
    }

    suspend fun create(id: UUID, orderId: UUID, amount: Int): Payment {
        val payment = Payment(id, amount)
        payment.create(orderId)
        return payment
    }

    inner class Payment internal constructor(val id: UUID, val amount: Int) {
        private val history = mutableListOf<EventRecord>()
        private lateinit var append: Append

        // Tiny ES still generates the versions and payloads and applies the domain transitions.
        private val localStore = object : EventStore by store {
            override fun findEventRecordsWithAggregateVersionGraterThan(
                aggregateTableName: String, aggregateId: Any, aggregateVersion: Long,
            ) = history.filter { it.aggregateVersion > aggregateVersion }

            override fun insertEventRecord(aggregateTableName: String, eventRecord: EventRecord) {
                append = Append(aggregateTableName, eventRecord, CompletableDeferred())
            }
        }
        private val service = EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>(
            PaymentAggregate::class, registry, mapper, properties, localStore,
        )

        internal suspend fun create(orderId: UUID) {
            service.create { it.create(id, orderId, amount) }
            commit()
        }

        suspend fun update(command: (PaymentAggregateState) -> Event<PaymentAggregate>) {
            service.update(id, command = command)
            commit()
        }

        private suspend fun commit() {
            pending.send(append)
            append.committed.await()
            history.add(append.record)
        }
    }

    @PreDestroy
    override fun close() {
        pending.close()
        runBlocking { writer.join() }
    }
}
