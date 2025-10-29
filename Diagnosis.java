
class Diagnosis {
	public static void main(String[] args) throws Exception {
		//1. ENV + CHECKPOINTING + PARALLELISM
		StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
		env.Checkpointing(1000);
		env.setParallelism(2);

		//2. SOURCE 1 & 2
		KafkaSource<Diagnosis> newDiagnosisSrc = KafkaSource.<Diagnosis>builder()
				.setBootStrapServers("localhost:9091")
				.setTopics("new diagnosis topic")
				.setGroupId("flink-job")
				.setStartingOffsets(OffsetsInitializer.latest())
				.setValueOnlyDeserialzier(new DiagnosisDeserialzier())
				.build();

		KafkaSource<Diagnosis> historicalSrc = KafkaSource.<Diagnosis>builder()
				.setBootStrapServers("localhost:9092")
				.setTopics("historical_diagnosis_topic")
				.setGroupId("flink-job")
				.setStartingOffsets(OffsetsInitializer.latest())
				.setValueOnlyDeserialzier(new DiagnosisDeserialzier())
				.build();



		//3. Stream + watermarking
		DataStream<Diagnosis> newDiagnosisStream = env.fromSource(newDiagnosisSrc, WaterMarkStrategy.noWatermarks(), "NewDiagnosisSource");
		DataStream<Diagnosis> historicalDiagnosisStream = env.fromSource(historicalSrc, WaterMarkStrategy.noWatermarks(), "Historical Diagnosis");
		DataStream<FinalDiagnosis> globalDiagnosisStream = env.fromSource(historicalSrc, WaterMarkStrategy.noWatermarks(), "Historical Diagnosis");

		//4. CONNECT + PROCESS
		DataStream<EnrichedDiagnosis> joinedStream =
							newDiagnosisStream.keyBy(Diagnosis::getPatientId)
							.connect(historicalDiagnosisStream.keyBy(Diagnosis::getPatientId))
							.process(new PatientDiagnosisJoin());

		//finalStream preparation

		DataStream<FinalDiagnosis> finalStream = joinedStream.keyBy(EnrichedDiagnosis::getDiseaseKey)
					.connect(gloableDiagnososStream.keyBy(GlobalDiagnosis::getDiseaseKey))
					.process(new GlobalCodeJoin());

		//5. SINK PREP
		val sink = KafkaSink.<FinalDiagnosis>builder()
   				.setBootstrapServers("localhost:9092")
    			.setRecordSerializer(KafkaRecordSerializationSchema.builder()
        		.setTopic("enriched_diagnosis_topic")
        		.setValueSerializationSchema(new FinalDiagnosisSerializer())
        		.build())
    		.build();
		

		//6. SINk
    	finalStream.sinkTo(sink);
	}

	public static class PatientDiagnosisJoin extends KeyedCoProcessFunction<String, Diagnosis, Diagnosis, EnrichedDiagnosis> {
		//To remember what we got from each stream for a given key
		//1. MAP/Value State

		private transient MapState<String, Diagnosis> newDiagnosisState;
		private transient MapState<String, Diagnosis> historicalState;

		@Override
		public void open(Configuration parameters) {
			MapStateDescriptor<String, Diagnosis> newDesc = 
				new MapStateDescriptor<>("newDiagnosisState", String.class, Diagnosis.class);


			MapStateDescriptor<String, Diagnosis> histDesc = 
				new MapStateDescriptor<>("historicalState", String.class, Diagnosis.class);


			newDiagnosisState = getRuntimeContext().getMapState(newDesc);
			historicalState = getRuntimeContext().getMapState(histDesc);
		}

		@Override
		public void processElement1(Diagnosis newDiag, Context ctx, Collector<EnrichedDiagnosis> out) throws Exception {
			//save newDiag
			newDiagnosis.put(newDiag.patientId, newDiag);

			Diagnosis hist = historicalState.get(newDiag.getPatientId());
			if (hist != null) {
				out.collect(new EnrichedDiagnosis(newDiag, hist));
			}

		}

		@Override
		public void processElement2(Diagnosis hist, Context ctx, Collector<EnrichedDiagnosis> out) throws Exception {
			//Save historical data
			historicalState.put(hist.getPatientId, hist);
			Diagnosis newDiag = newDiaganosisState.get(hist.getPatientId());
			if (newDiag != null) {
				out.collect(new EnrichedDiagnosis(newDiag, hist));
			}
		}
	}

	public static class GlobalCodeJoin extends KeyedCoProcessFunction<String, EnrichedDiagnosis, GlobalDiagnosis, FinalDiagnosis> {
		private MapState<String, GlobalDiagnosis> globalState;

		@Override
		public void open(Configuration parameters) {
			MapStateDescriptor<String, GlobalDiagnosis> dec = new MapStateDescriptor("globalstate", String.class, GlobalDiagnosis.class);
			globalsState = getRuntimeContext().getMapState(dec);
		}


		@Override
		public void processElement1(EnrichedDiagnosis diagnosis, Context ctx, Collector<FinalDiagnosis> out) throws Exception {
			GlobalDiagnosis g = gloablState.get(diagnosis.getDiseaseKey());
			if (g != null) {
				diagnosis.setDiseaseCode(g.getCode());
				out.collect(new FinalDiagnosis)
			}
		}

		@Override
	    public void processElement2(GlobalDiagnosis g, Context ctx, Collector<FinalDiagnosis> out) throws Exception {
	        globalState.put(g.getDiseaseKey(), g);
	    }
	}
}
