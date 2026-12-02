package io.kestra.plugin.influxdb;

import java.io.BufferedInputStream;
import java.io.InputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;

import com.influxdb.client.InfluxDBClient;
import com.influxdb.client.WriteApiBlocking;
import com.influxdb.client.write.Point;

import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.FileSerde;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Abstract base class for loading data to InfluxDB from files
 */
@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Plugin(
    metrics = {
        @Metric(
            name = "records",
            type = Counter.TYPE,
            unit = "count",
            description = "Number of records written to InfluxDB"
        )
    }
)
public abstract class AbstractLoad extends AbstractTask implements RunnableTask<AbstractLoad.Output> {
    @Schema(
        title = "Source file URI",
        description = "URI in internal storage (e.g., `kestra://...`) containing the data to load"
    )
    @NotNull
    @PluginProperty(internalStorageURI = true, group = "main")
    private Property<String> from;

    @Schema(
        title = "Chunk size per write",
        description = "Number of points per batch when writing to InfluxDB; defaults to 1000"
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<Integer> chunk = Property.ofValue(1000);

    /**
     * Abstract method to transform input data into Points
     *
     * @param runContext the run context
     * @param inputStream the source data
     * @return a Flux of Points
     */
    protected abstract Flux<Point> source(RunContext runContext, InputStream inputStream) throws Exception;

    @Override
    public Output run(RunContext runContext) throws Exception {
        Logger logger = runContext.logger();
        URI from = URI.create(runContext.render(this.from).as(String.class).orElseThrow());
        AtomicInteger count = new AtomicInteger();

        try (
            InfluxDBClient client = this.connection.client(runContext);
            InputStream inputStream = new BufferedInputStream(runContext.storage().getFile(from), FileSerde.BUFFER_SIZE)
        ) {
            WriteApiBlocking writeApi = client.getWriteApiBlocking();
            String renderedBucket = runContext.render(bucket).as(String.class).orElseThrow();
            String renderedOrg = runContext.render(org).as(String.class).orElseThrow();
            Integer renderedChunk = runContext.render(this.chunk).as(Integer.class).orElse(1000);

            Mono<Long> result = this.source(runContext, inputStream)
                .doOnNext(point -> count.incrementAndGet())
                .buffer(renderedChunk)
                .map(points ->
                {
                    List<Point> batch = new ArrayList<>(points);
                    writeApi.writePoints(renderedBucket, renderedOrg, batch);
                    return batch.size();
                })
                .count();

            Long batchCount = result.block();
            runContext.metric(Counter.of("records", count.get()));

            logger.info(
                "Successfully sent {} batches for {} records",
                batchCount,
                count.get()
            );

            return Output.builder()
                .recordCount(count.get())
                .build();
        } catch (RuntimeException e) {
            throw InfluxDBConnection.translate(e);
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "Number of records written to InfluxDB")
        private final Integer recordCount;
    }
}
