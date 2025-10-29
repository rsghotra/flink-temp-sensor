import java.time.Duration;
import org.apache.flink.connector.kafka.source.KafkaSoure;
import ord.apache.flink.api.common.eventtime.WatermarkStrategy;


public class EnrichedTaxPipeline {
	public static void main(String[] args) throws Exception {
		final StreamExecutionEnvrionment env = StreamExecutionEnvrionment.getExecutionEnvironment();

		//1. Build ENV
		//checkpointing + parallelism
		env.Checkpointing(10000);
		env.getCheckpointConfig().setCheckpointStorage("file:////tmp/flink-checkpoints");
		env.getCheckpointConfig().enableExternalizedCheckpoints(CheckpontConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
		env.setParallelism(2);

		Object mapper = new ObjectMapper();

		//2. Setup SOURCE
		//kafka source 1
		KafkaSource<String> taxSource = KafkaSource.<String>builder()
				.setBootstrapServers("localhost:9092")
				.setTopics("tax-events")
				.setGroupId("tax-group")
				.setStartingOffsets(OffsetsInitializer.latest())
				.setValueOnlyDeserializer(new SimpleStringSchema())
				.build();

		//kafka source 2
		KafkaSource<String> clientSource = KafkaSource.<String>builder()
				.setBootstrapServers("localhost:9092")
				.setTopics("client-metadata")
				.setGroupId("client-group")
				.setStartingOffsets(OffsetsInitializer.latest())
				.setValueOnlyDeserializer(new SimpleStringSchema())
				.build();


		//3. Buld STREAM + WATERMARK
		DataStream<String> taxStream = env.fromSource(taxSource, WatermarkStrategy.noWatermarks(), "Tax Source");
		DataStream<String> clientStream = env.fromSource(clientSource, WatermarkStrategy.noWatermarks(), "Client Source");

		//4. CONNECT + PROCESS

		DataStream<String> enrichedStream = taxStream.keyBy(node -> node.get("clientId").asText())
						.connect(clientStream.keyBy(node -> node.get("clientId").asText()))
						.process(new EnrichmentFunction())
						.name("Enrichment and Aggregation");


		//5. SINK PREP
		file FileSink<String> s3Sink = FileSink
						.forRowFormat(new Path("s3://your-bucket/enriched-output/"), new SimpleStringEncoder<String>("UTF-8"))
						.withRollingPolicy(DefaultRollingPoilicy.builder()
								.withRolloverInterval(Duration.ofMinutes(15))
								.withInactivityInterval(Duration.ofMinutes(5))
								.withMaxPartSize(1024*1024*128)
								.build())
						.build();

		//6. SINK
		 enrichedStream.sinkTo(s3Sink);
		 env.execute("Flink Kafka Join + S3 Pipeline");

	}

	static class EnrichmentFunction extends KeyedCoProcessFunction<String, JsonNode, JsonNode, String> {
		
		//1. MAPSTATE/VALUE STATE
		private transient MapState<String, JsonNode> clientState;
		private transient MapState<String, Double> aggState;
		private final ObjectMapper mapper = new ObjectMapper();

		@Override
		public void open(Configuration parameters) {
			clientState = getRuntimeContext().getMapState(new MapStateDescriptor<>("clients, String.class, JsonNode.class"));
			aggState = getRuntimeContext().getMapState(new MapStateDescriptor<>("aggregates", String.class, Double.class));

		}

		@Override
		public void processElement1(JsonNode taxEvent, Context ctx, Collector<String> out) throws Exception {
			String clientId = taxEvent.get("clientId").asText();
			double amount = taxEvent.get("amount").asDouble();

			JsonNode clientInfo = clientState.get(clientId);

			if (clientInfo != null) {
				//join and aggregate
				double newTotal = aggState.contains(clientId) ? aggState.get(clientId) + amount: amount;

				aggState.put(clientId, newTotal);

				String result = String.format("%s, %s, %s, %s", clientId, clientInfo.get("name").asText(), newTotal);
				out.collect(result);
			}
		}

		@Override
		public void processElement2(JsonNode clientEvent, Context ctx, Collector<String> out) throws Exception {
			String clientId = clientEvent.get("clientid").asText();
			clientState.put(clientId, clientEvent);

			String result = String.format("%s, %s, %s, %s", clientId, clientInfo.get("name").asText(), newTotal);
			out.collect(result);
		}
	}
}
