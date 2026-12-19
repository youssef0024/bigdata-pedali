# Projet Pedali - Plateforme Big Data 100 % Opérationnelle

## 1. Démarrage immédiat (Sans conflit de ports)
Tous les ports hôtes ont été décalés (`18080`, `18899`, `19092`, `18333`, `14040`) pour éviter tout conflit sur Windows :
```powershell
docker compose up -d
```
Au démarrage, `pedali-jupyter` installe automatiquement les dépendances Python (`boto3`, `kafka-python`, `matplotlib`, `networkx`, `pandas`), génère les 400 stations (`stations.json`) + 50 000 trajets (`trips_history.jsonl`), crée le bucket S3 `lake` et le topic Kafka `trips` (3 partitions).

### Interfaces Web (Captures d'écran)
- **Spark Master UI (2 Workers actifs)** : http://localhost:18080
- **Jupyter Lab (sans mot de passe)** : http://localhost:18899
- **Spark Application UI (pendant exécution)** : http://localhost:14040

---

## 2. Exécution pas à pas pour obtenir tous les résultats et captures

### Partie 1 — Cluster Check
```powershell
docker exec -it pedali-jupyter spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4 /home/jovyan/work/scripts/part1_cluster_check.py
```

### Partie 2 — Traitement Batch RDD
```powershell
docker exec -it pedali-jupyter spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4 /home/jovyan/work/scripts/part2_rdd_batch.py
```

### Partie 3 — Spark SQL, DataFrames, EXPLAIN & Parquet Silver
```powershell
docker exec -it pedali-jupyter spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4 /home/jovyan/work/scripts/part3_spark_sql.py
```

### Partie 4 — Structured Streaming depuis Kafka (Bronze + Watermark 10 min)
1. Lancer le générateur Kafka en arrière-plan (20 événements/seconde) :
   ```powershell
   docker exec -d pedali-jupyter python /home/jovyan/work/producer/producer.py --mode kafka --rate 20
   ```
2. Lancer le streaming Bronze + Console (laisser tourner 2-3 micro-batches pour la capture, puis `Ctrl+C`) :
   ```powershell
   docker exec -it pedali-jupyter spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 /home/jovyan/work/scripts/part4_streaming_bronze.py
   ```

### Partie 5 — Pipeline Production (Silver Parquet + Gold Delta Lake + Windows)
1. Lancer le pipeline production (laisser tourner 1 à 2 minutes, puis `Ctrl+C` pour tester l'arrêt/reprise) :
   ```powershell
   docker exec -it pedali-jupyter spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,io.delta:delta-spark_2.12:3.1.0 /home/jovyan/work/scripts/part5_streaming_silver_gold.py
   ```
2. Vérifier les couches Bronze/Silver/Gold + `DESCRIBE HISTORY` Delta :
   ```powershell
   docker exec -it pedali-jupyter spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4,io.delta:delta-spark_2.12:3.1.0 /home/jovyan/work/scripts/part5_verify_delta_and_lake.py
   ```
3. Vérifier les Consumer Groups Kafka :
   ```powershell
   docker exec -it pedali-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
   ```

### Partie 6 — Analyse de Graphes (GraphFrames PySpark & GraphX Scala)
1. **GraphFrames (PySpark + Rééquilibrage + Carte PNG)** :
   ```powershell
   docker exec -it pedali-jupyter spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4,graphframes:graphframes:0.8.3-spark3.5-s_2.12 /home/jovyan/work/scripts/part6_graphframes.py
   ```
   -> L'image du réseau de Casablanca est générée directement dans votre dossier local `outputs/reseau_casablanca.png`.
2. **GraphX (Scala : PageRank, Connected Components, Shortest Paths)** :
   ```powershell
   docker exec -it pedali-jupyter spark-shell --master spark://spark-master:7077 --packages org.apache.hadoop:hadoop-aws:3.3.4 -i /home/jovyan/work/scripts/part6_graphx.scala
   ```
