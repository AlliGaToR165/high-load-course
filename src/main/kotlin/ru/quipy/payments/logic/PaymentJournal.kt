package ru.quipy.payments.logic

import jakarta.annotation.PreDestroy
import org.springframework.stereotype.Service
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.AggregateRegistry
import ru.quipy.core.EventSourcingProperties
import ru.quipy.core.EventSourcingService
import ru.quipy.database.EventStore
import ru.quipy.domain.Event
import ru.quipy.domain.EventRecord
import ru.quipy.mapper.EventMapper
import ru.quipy.payments.api.PaymentAggregate
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/** A payment has one owner from creation through the last retry. Only its committed events are replayed. */
@Service
class PaymentJournal(
    private val store: EventStore,
    private val registry: AggregateRegistry,
    private val mapper: EventMapper,
    private val properties: EventSourcingProperties,
) : AutoCloseable {
    private val writer = Executors.newSingleThreadExecutor(NamedThreadFactory("payment-writer"))
    private var pending: Batch? = null

    private class Batch(val table: String) {
        val records = mutableListOf<EventRecord>()
        val committed = CompletableFuture<Unit>()
    }

    // Each admitted payment waits for its commit before submitting another event.
    // The writer detaches a batch under the lock, then performs JDBC outside it.
    @Synchronized
    private fun append(table: String, record: EventRecord): CompletableFuture<Unit> {
        check(!writer.isShutdown) { "Payment journal is closed" }
        val batch = pending?.takeIf { it.records.size < 256 && it.table == table } ?: Batch(table).also { next ->
            writer.execute { flush(next) }
            pending = next
        }
        batch.records.add(record)
        return batch.committed
    }

    private fun flush(batch: Batch) {
        synchronized(this) {
            if (pending === batch) pending = null
        }
        try {
            store.insertEventRecords(batch.table, batch.records)
            batch.committed.complete(Unit)
        } catch (e: Exception) {
            batch.committed.completeExceptionally(e)
        }
    }

    fun create(id: UUID, orderId: UUID, amount: Int): CompletableFuture<Payment> {
        val payment = Payment(id, amount)
        return payment.create(orderId).thenApply { payment }
    }

    inner class Payment internal constructor(val id: UUID, val amount: Int) {
        private val history = mutableListOf<EventRecord>()
        private lateinit var committed: CompletableFuture<Unit>

        // Tiny ES still generates the versions and payloads and applies the domain transitions.
        private val localStore = object : EventStore by store {
            override fun findEventRecordsWithAggregateVersionGraterThan(
                aggregateTableName: String, aggregateId: Any, aggregateVersion: Long,
            ) = history.filter { it.aggregateVersion > aggregateVersion }

            override fun insertEventRecord(aggregateTableName: String, eventRecord: EventRecord) {
                committed = append(aggregateTableName, eventRecord).thenApplyAsync {
                    history.add(eventRecord)
                    Unit
                }
            }
        }
        private val service = EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>(
            PaymentAggregate::class, registry, mapper, properties, localStore,
        )

        internal fun create(orderId: UUID): CompletableFuture<Unit> {
            service.create { it.create(id, orderId, amount) }
            return committed
        }

        fun update(command: (PaymentAggregateState) -> Event<PaymentAggregate>): CompletableFuture<Unit> {
            service.update(id, command = command)
            return committed
        }
    }

    @PreDestroy
    override fun close() {
        synchronized(this) { writer.shutdown() }
        check(writer.awaitTermination(30, TimeUnit.SECONDS)) { "Payment journal did not drain" }
    }
}
