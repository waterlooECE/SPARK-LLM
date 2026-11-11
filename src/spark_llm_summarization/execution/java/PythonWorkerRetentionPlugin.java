package org.sparkllm.runtime;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import sun.misc.Unsafe;

import org.apache.spark.SparkContext;
import org.apache.spark.api.plugin.DriverPlugin;
import org.apache.spark.api.plugin.ExecutorPlugin;
import org.apache.spark.api.plugin.PluginContext;
import org.apache.spark.api.plugin.SparkPlugin;

/** Preserve process-owned models across an idle barrier in Spark 4.0.1. */
public final class PythonWorkerRetentionPlugin implements SparkPlugin {
    private static synchronized void retainWorkers(PluginContext context) {
        if (!"4.0.1".equals(org.apache.spark.package$.MODULE$.SPARK_VERSION())
            || Runtime.version().feature() != 21) {
            throw new IllegalStateException("Worker retention requires Spark 4.0.1 / Java 21");
        }

        long seconds = Long.parseLong(
            context.conf().get("spark.sparkllm.pythonWorkerIdleSeconds", "86400")
        );
        if (seconds < 600 || seconds > 86400) {
            throw new IllegalArgumentException("Retention must be 600 to 86400 seconds");
        }

        try {
            Class<?> factory = Class.forName(
                "org.apache.spark.api.python.PythonWorkerFactory$"
            );
            Object module = factory.getField("MODULE$").get(null);
            Field timeout = factory.getDeclaredField("IDLE_WORKER_TIMEOUT_NS");
            if (!timeout.trySetAccessible()) {
                throw new IllegalStateException("Worker timeout field is inaccessible");
            }

            long expected = TimeUnit.MINUTES.toNanos(1);
            long requested = TimeUnit.SECONDS.toNanos(seconds);
            long previous = timeout.getLong(module);
            if (previous != expected && previous != requested) {
                throw new IllegalStateException("Unexpected worker timeout: " + previous);
            }

            // Scala emits this value as a static final field, without a JVM constant.
            // Install the application-local override before any worker factory starts.
            Field singleton = Unsafe.class.getDeclaredField("theUnsafe");
            if (!singleton.trySetAccessible()) {
                throw new IllegalStateException("Java 21 field access is unavailable");
            }
            Unsafe memory = (Unsafe) singleton.get(null);
            memory.putLongVolatile(
                memory.staticFieldBase(timeout), memory.staticFieldOffset(timeout), requested
            );
            long actual = (Long) factory.getMethod("IDLE_WORKER_TIMEOUT_NS").invoke(module);
            if (actual != requested) {
                throw new IllegalStateException("Worker timeout update was ineffective");
            }

            System.err.println(
                "SPARK_LLM_WORKER_RETENTION_OK executor=" + context.executorID()
                + " previous_ns=" + previous + " retained_ns=" + actual
            );
        } catch (ReflectiveOperationException exception) {
            throw new IllegalStateException("Cannot retain Spark Python workers", exception);
        }
    }

    @Override
    public DriverPlugin driverPlugin() {
        return new DriverPlugin() {
            @Override
            public Map<String, String> init(SparkContext spark, PluginContext context) {
                retainWorkers(context);
                return Collections.emptyMap();
            }
        };
    }

    @Override
    public ExecutorPlugin executorPlugin() {
        return new ExecutorPlugin() {
            @Override
            public void init(PluginContext context, Map<String, String> extraConf) {
                retainWorkers(context);
            }
        };
    }
}
