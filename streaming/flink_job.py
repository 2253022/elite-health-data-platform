import json

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream.functions import ReduceFunction
from pyflink.common.time import Time
from pyflink.datastream.window import TumblingProcessingTimeWindows


# -----------------------------------
# 1. ENVIRONMENT
# -----------------------------------
env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(1)

# 👇 REQUIRED: attach Kafka connector JAR
#env.add_jars(
 #   "file:///home/userlefa/elite-health-platform/streaming/flink-sql-connector-kafka-3.0.2-1.18.jar"
#)

# -----------------------------------
# 2. KAFKA SOURCE
# -----------------------------------
source = KafkaSource.builder() \
    .set_bootstrap_servers("elite-health-platform-kafka-1:9092") \
    .set_topics("health-data") \
    .set_group_id("flink-group") \
    .set_value_only_deserializer(SimpleStringSchema()) \
    .build()

stream = env.from_source(
    source,
    WatermarkStrategy.no_watermarks(),
    "Kafka Source"
)


# -----------------------------------
# 3. PARSE JSON + ADD COUNT
# -----------------------------------
def parse_event(msg):
    try:
        data = json.loads(msg)
        return (
            data["country"],
            int(data["year"]),
            data["indicator"],
            float(data["value"]),
            1  # 👈 count
        )
    except:
        return None


parsed = stream.map(parse_event).filter(lambda x: x is not None)


# -----------------------------------
# 4. KEY BY
# -----------------------------------
keyed = parsed.key_by(lambda x: (x[0], x[1], x[2]))


# -----------------------------------
# 5. REDUCER (SUM + COUNT)
# -----------------------------------
class AvgReducer(ReduceFunction):
    def reduce(self, a, b):
        return (
            a[0],
            a[1],
            a[2],
            a[3] + b[3],  # sum
            a[4] + b[4]   # count
        )


# -----------------------------------
# 6. WINDOWED AGGREGATION (REAL-TIME)
# -----------------------------------
windowed = keyed \
    .window(TumblingProcessingTimeWindows.of(Time.seconds(10))) \
    .reduce(AvgReducer())


# -----------------------------------
# 7. FORMAT OUTPUT
# -----------------------------------
def format_output(x):
    country, year, indicator, total, count = x
    avg = total / count
    return f"Country={country}, Year={year}, Indicator={indicator}, Avg={avg:.2f}"


result = windowed.map(format_output)


# -----------------------------------
# 8. OUTPUT
# -----------------------------------
result.print()


# -----------------------------------
# 9. EXECUTE
# -----------------------------------
env.execute("Health Data Streaming Job")
