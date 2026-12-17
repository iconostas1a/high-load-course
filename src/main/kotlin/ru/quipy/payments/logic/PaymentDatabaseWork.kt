package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.springframework.jdbc.support.JdbcTransactionManager
import org.springframework.stereotype.Component
import org.springframework.transaction.support.TransactionTemplate
import ru.quipy.core.exceptions.DuplicateEventIdException
import ru.quipy.database.EventStore
import ru.quipy.domain.Event
import ru.quipy.domain.EventRecord
import ru.quipy.mapper.EventMapper
import ru.quipy.payments.api.PAYMENT_AGGREGATE_TABLE
import ru.quipy.payments.api.PaymentAggregate
import java.util.UUID
import javax.sql.DataSource

@Component
class PaymentDatabaseWork(
    meterRegistry: MeterRegistry,
    private val eventStore: EventStore,
    private val eventMapper: EventMapper,
    dataSource: DataSource,
) {
    private val transaction = TransactionTemplate(JdbcTransactionManager(dataSource))
    private val pending = Channel<Write>(512)
    private val batchEvents = meterRegistry.summary("online_shop_payment_db_batch_events")
    private val writer = CoroutineScope(Dispatchers.IO).launch {
        for (first in pending) {
            val batch = ArrayList<Write>(128)
            batch.add(first)
            delay(8)
            while (batch.size < 128) {
                batch.add(pending.tryReceive().getOrNull() ?: break)
            }
            writeBatch(batch)
        }
    }

    suspend fun prepare(paymentId: UUID, created: Event<PaymentAggregate>, submitted: Event<PaymentAggregate>) {
        enqueue(listOf(record(paymentId, 1, created), record(paymentId, 2, submitted)))
    }

    suspend fun complete(paymentId: UUID, processed: Event<PaymentAggregate>) {
        enqueue(listOf(record(paymentId, 3, processed)))
    }

    private fun record(paymentId: UUID, version: Long, event: Event<PaymentAggregate>): EventRecord {
        event.version = version
        return EventRecord(
            id = "$paymentId-$version",
            aggregateId = paymentId,
            aggregateVersion = version,
            eventTitle = event.name,
            payload = eventMapper.eventToString<PaymentAggregate>(event),
            sagaContext = event.sagaContext,
        )
    }

    private suspend fun enqueue(events: List<EventRecord>) {
        val write = Write(events)
        pending.send(write)
        write.committed.await()
    }

    private fun writeBatch(batch: List<Write>) {
        val events = batch.flatMap { it.events }
        try {
            transaction.executeWithoutResult { eventStore.insertEventRecords(PAYMENT_AGGREGATE_TABLE, events) }
        } catch (exception: DuplicateEventIdException) {
            if (batch.size == 1) {
                finish(batch, exception)
            } else {
                val middle = batch.size / 2
                writeBatch(batch.subList(0, middle))
                writeBatch(batch.subList(middle, batch.size))
            }
            return
        } catch (exception: Exception) {
            finish(batch, exception)
            return
        }
        batchEvents.record(events.size.toDouble())
        finish(batch)
    }

    private fun finish(batch: List<Write>, failure: Exception? = null) {
        for (write in batch) {
            if (failure == null) write.committed.complete(Unit)
            else write.committed.completeExceptionally(failure)
        }
    }

    @PreDestroy
    fun drain() {
        pending.close()
        runBlocking { writer.join() }
    }

    private class Write(val events: List<EventRecord>) {
        val committed = CompletableDeferred<Unit>()
    }
}