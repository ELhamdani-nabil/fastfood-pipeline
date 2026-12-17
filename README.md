# FastFood.ma — Pipeline Big Data temps réel

Projet Écosystème Big Data 2 — 5e année EMSI, année universitaire 2026-2027.

## 1. Contexte et architecture

FastFood.ma est une plateforme fictive de livraison de repas à Casablanca, Rabat, Marrakech et Tanger. Le projet analyse les événements de commandes (`CREATED`, `PICKED_UP`, `DELIVERED`, `CANCELLED`) pour suivre le chiffre d’affaires, le volume de commandes, les annulations et l’activité des livreurs.

```text
producer.py -> Kafka (orders, 3 partitions)
                    |
                    v
           Spark Structured Streaming
             |        |         |
          Bronze    Silver    Gold
           JSON     Parquet   Delta/Parquet
                    \___________/
                         |
                        MinIO
```

Les couches sont logiques : dans le code actuel, les requêtes de streaming Bronze, Silver et Gold lisent Kafka indépendamment, avec leurs checkpoints propres. Gold applique également le nettoyage et le dédoublonnage en amont des agrégations.

### Technologies

| Composant | Version dans le projet | Rôle |
|---|---|---|
| Apache Spark / PySpark | 3.5.1 | Traitement distribué, batch et streaming |
| Apache Kafka | 3.7.0 (KRaft) | Ingestion des événements |
| Delta Lake | 3.2.0 | Tables transactionnelles et historique |
| GraphFrames | 0.8.3 pour Spark 3.5 / Scala 2.12 | Analyse de graphes |
| MinIO | Image configurée dans Compose | Data Lake compatible S3 |
| JupyterLab | Installé par le Dockerfile | Exécution des scripts PySpark |
| Docker Compose | Version récente | Déploiement local des services |

## 2. Préparer l'environnement

Sous Windows : installer WSL 2, Docker Desktop, Git et un éditeur (VS Code par exemple). Démarrer Docker Desktop. Python, Java et Spark sont fournis dans les conteneurs : leur installation sur Windows n'est pas nécessaire pour les commandes ci-dessous.

Cloner le dépôt (si accès autorisé) ou extraire le ZIP, puis ouvrir un terminal PowerShell dans la racine contenant `docker-compose.yml`.

```powershell
docker --version
docker compose version
docker compose config --services
docker compose up -d --build
docker compose ps -a
```

Le premier démarrage télécharge les images et bibliothèques. Les services Kafka, MinIO, Spark Master, les deux workers et Jupyter doivent être actifs. `minio-init` est un service d'initialisation qui se termine normalement après la création du bucket ; vérifier que `lake` est effectivement présent.

| Interface | Adresse locale |
|---|---|
| Spark Master | http://localhost:8080 |
| Spark Worker 1 | http://localhost:8081 |
| Spark Worker 2 | http://localhost:8082 |
| MinIO | http://localhost:9001 |
| JupyterLab | http://localhost:8888 |
| Spark UI (application en cours) | http://localhost:4040 |

MinIO utilise `minioadmin` / `minioadmin` dans cette configuration pédagogique locale. Ces identifiants et l'accès Jupyter sans mot de passe ne doivent pas être exposés publiquement.

## 3. Initialiser Kafka et le Data Lake

Créer et vérifier le topic `orders` (3 partitions, réplication 1) :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic orders --partitions 3 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders
```

Le référentiel `restaurants.json` contient 200 restaurants. L’historique `orders_history.jsonl` contient 50 000 événements. Si l'historique n'est pas fourni avec le dépôt, le générer :

```powershell
docker compose exec -w /home/spark/project jupyter python3 producer.py --mode file --n 50000
```

Importer les fichiers dans MinIO depuis PowerShell, à la racine du projet :

```powershell
docker compose run --rm --no-deps -v "${PWD}:/input:ro" --entrypoint /bin/sh minio-init -c "mc alias set local http://minio:9000 minioadmin minioadmin && mc mb --ignore-existing local/lake && mc cp /input/restaurants.json local/lake/bronze/restaurants.json && mc cp /input/orders_history.jsonl local/lake/bronze/history/orders_history.jsonl && mc ls --recursive local/lake/"
```

## 4. Jalon 1 — Batch et graphes

Lancer les scripts successivement dans le conteneur Jupyter. Les quatre scripts attendent une pression sur Entrée en fin d'exécution pour permettre les captures des interfaces Spark. Ne passer au script suivant qu'après leur arrêt.

```powershell
# Partie 1 — Cluster et test distribué
docker compose exec -w /home/spark/work jupyter python3 p1_cluster.py

# Partie 2 — RDD : CA, panier moyen, top restaurants, lineage
docker compose exec -w /home/spark/work jupyter python3 p2_rdd.py

# Partie 3 — DataFrames, Spark SQL, jointures, UDF, EXPLAIN et Parquet
docker compose exec -w /home/spark/work jupyter python3 p3_sql.py

# Partie 4 — GraphFrames : degrés, PageRank, composantes, motifs, aggregateMessages
docker compose exec -w /home/spark/work jupyter python3 p4_graph.py
```

La partie 4 dépend de la sortie historique `lake/silver/orders_history/` créée par la partie 3. Le premier lancement complet de Spark peut également télécharger les dépendances Maven.

## 5. Jalon 2 — Partie 5 : Structured Streaming

### Terminal 1 : producteur Kafka

```powershell
docker compose exec -w /home/spark/project jupyter python3 -u producer.py --mode kafka --bootstrap kafka:9092 --rate 20
```

Laisser le producteur actif pendant les tests de streaming. Il génère environ 20 événements/s, avec une simulation de doublons et de retards.

### Terminal 2 : streaming Spark

Exécuter les modes un par un, arrêter chaque requête proprement avec Ctrl+C après plusieurs micro-batches. Le mode Bronze a été vérifié sur l'environnement de reprise du projet.

```powershell
docker compose exec -w /home/spark/work jupyter python3 -u p5_stream.py --only console --offsets earliest
docker compose exec -w /home/spark/work jupyter python3 -u p5_stream.py --only bronze --offsets earliest
docker compose exec -w /home/spark/work jupyter python3 -u p5_stream.py --only counts --offsets earliest
docker compose exec -w /home/spark/work jupyter python3 -u p5_stream.py --only watermark --offsets earliest
```

Le mode `console` affiche les événements parsés, `bronze` stocke le JSON brut avec partition et offset, `counts` compte les événements par ville/statut et `watermark` affiche des statistiques par fenêtre et les rejets par watermark. Pour la soutenance, conserver plusieurs micro-batches console et les statistiques watermark.

Le script `inject_late.py` permet d'injecter des retards contrôlés. Il crée des événements dont la ville est un marqueur de test : utiliser un topic de test séparé et des sorties isolées pour ne pas polluer les KPI normaux. Le rejet dépend du watermark effectivement atteint et, pour les agrégations, de la fermeture de la fenêtre concernée.

## 6. Jalon 2 — Partie 6 : Pipeline de production

Le producteur doit être actif. Lancer les traitements successivement dans le terminal 2 (les checkpoints et résultats sont conservés entre les arrêts). Chaque traitement a son propre checkpoint dans `p6_main`.

```powershell
# Silver : parsing, watermark, dédoublonnage, enrichissement, Parquet
docker compose exec -w /home/spark/work jupyter python3 -u p6_prod.py --only silver --offsets earliest --max-offsets 5000

# Gold : fenêtre tumbling 10 min, nombre de créations et livraisons, CA
docker compose exec -w /home/spark/work jupyter python3 -u p6_prod.py --only gold --offsets earliest --max-offsets 5000

# Fenêtre glissante 10 min, pas de 5 min : ratio annulations / créations
docker compose exec -w /home/spark/work jupyter python3 -u p6_prod.py --only sliding --offsets earliest --max-offsets 5000

# Fenêtre de session, inactivité de 5 min, par livreur
docker compose exec -w /home/spark/work jupyter python3 -u p6_prod.py --only session --offsets earliest --max-offsets 5000
```

Arrêter chaque requête avec Ctrl+C avant de lancer la suivante. Les agrégations utilisent le mode append : les fenêtres ne sont publiées qu'une fois finalisées par le watermark. Une session de livreur reste ouverte tant que l'activité continue sans pause suffisante. `work_duration_s` représente la différence entre le premier et le dernier événement (hors délai d'inactivité de clôture) ; elle peut valoir 0 pour un seul événement.

Options principales : `--offsets earliest|latest`, `--max-offsets`, `--watermark` (10 minutes par défaut), `--trigger` (30 secondes par défaut), `--duration` pour un arrêt automatique, `--run` pour isoler les résultats et checkpoints, `--only` pour choisir la requête. Le dédoublonnage par défaut utilise `dropDuplicatesWithinWatermark(["order_id", "status"])` de Spark 3.5 afin de borner l'état tout en dédoublonnant sur la clé métier ; son efficacité est bornée par le watermark.

La configuration `failOnDataLoss=true` de la partie 6 fait échouer la requête si Spark détecte une possible perte d'offsets Kafka, plutôt que de continuer silencieusement. Elle ne garantit pas à elle seule l'absence de perte.

### Lecture et historique

Arrêter les requêtes Spark avant le contrôle batch pour obtenir un résultat stable :

```powershell
docker compose exec -w /home/spark/work jupyter python3 -u p6_read.py
```

Le script affiche le comptage Silver, les doublons, les KPI Gold, `DESCRIBE HISTORY` de la table Delta et les deux autres sorties. Les compteurs reflètent les fenêtres finalisées au moment du test. Les modes lancés à des moments différents peuvent avoir traité des plages Kafka différentes. Le ratio d'annulation compare les événements `CANCELLED` et `CREATED` dans la même fenêtre ; il ne s'agit pas d'un taux par cohorte de commandes.

## 7. Test de reprise et checkpoints

1. Lancer Silver et attendre plusieurs micro-batches.
2. Arrêter uniquement Silver, laisser Kafka et le producteur tourner.
3. Mesurer les lignes et les clés métier distinctes avant le redémarrage :

```powershell
docker compose exec -w /home/spark/work jupyter python3 -u -c "from common import get_spark, BASE; s=get_spark('silver_audit'); s.sparkContext.setLogLevel('WARN'); d=s.read.parquet(BASE+'/silver/orders_clean/'); n=d.count(); k=d.select('order_id','status').distinct().count(); print('Total:',n,'Distincts:',k,'Doublons:',n-k); s.stop()"
```

4. Attendre au moins deux minutes, puis relancer exactement la même commande Silver, en conservant le topic, le mode et le checkpoint. Vérifier la continuité des offsets.
5. Arrêter Silver et répéter la commande de comptage.

```powershell
docker compose run --rm --no-deps --entrypoint /bin/sh minio-init -c "mc alias set local http://minio:9000 minioadmin minioadmin && mc ls local/lake/checkpoints/p6_main/silver/commits/ && mc ls local/lake/checkpoints/p6_main/silver/offsets/"
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups
```

La commande Kafka peut ne pas afficher de groupes avec offsets validés : Spark Structured Streaming gère ses offsets dans les checkpoints. `startingOffsets` ne s'applique qu'à une nouvelle requête ; au redémarrage, le checkpoint prime. L'absence de doublons observée et la continuité des offsets démontrent la reprise du test. Les événements rejetés conformément au watermark ne sont pas une anomalie de reprise. Pour une garantie exactly-once complète, les offsets doivent rester disponibles et le sink doit être capable de rejouer sans double écriture. Le sink console n'offre pas cette garantie.

## 8. Résultats observés le 17 décembre 2026

| Indicateur | Résultat |
|---|---:|
| Test distribué du cluster | 4 950 |
| Parallélisme Spark | 4 cœurs |
| Silver avant interruption (lignes / distincts) | 23 534 / 23 534 |
| Silver après reprise (lignes / distincts) | 35 657 / 35 657 |
| Doublons constatés avant et après | 0 |
| Nouvelles lignes Silver après reprise | 12 123 |
| KPI tumbling lus dans Delta | 19 lignes |
| Historique Delta au moment du test | version 27 |
| KPI sliding lus | 23 lignes |
| Sessions livreurs lues | 21 lignes |

Ces mesures sont celles des captures de la session de tests et non des objectifs fixes ; une nouvelle exécution peut produire des valeurs différentes. La modification `failOnDataLoss=true` a été suivie d'un redémarrage réussi de Silver (batches 23 et 24). Les parties 2 à 4 sont issues du travail du jalon 1 et n'ont pas été réexécutées pendant cette session.

## 9. Organisation du Data Lake

```text
lake/
  bronze/
    history/orders_history.jsonl
    restaurants.json
    orders_raw/
  silver/
    orders_history/                  # Partie 3
    orders_clean/city=.../date=.../  # Partie 6
  gold/
    kpi_city_10min/_delta_log/       # Delta Lake
    cancel_rate_sliding/            # Parquet
    courier_sessions/               # Parquet
  checkpoints/
    p5_main/
    p6_main/
    graph/
```

Les dossiers apparaissent à mesure que les parties correspondantes sont exécutées. Vérifier leur contenu :

```powershell
docker compose run --rm --no-deps --entrypoint /bin/sh minio-init -c "mc alias set local http://minio:9000 minioadmin minioadmin && mc ls --recursive local/lake/"
```

## 10. Arrêter et reprendre l'environnement

Arrêter proprement le producteur et les requêtes avec Ctrl+C, puis :

```powershell
docker compose stop
```

Pour reprendre avec les conteneurs existants :

```powershell
docker compose start
```

Ne pas utiliser `docker compose down -v` si les résultats et checkpoints doivent être conservés. Le générateur actuel réinitialise son compteur d'identifiants à chaque nouveau processus : pour une nouvelle simulation indépendante, utiliser un nouveau topic et un nouveau `--run` pour toutes les requêtes, ou rendre les identifiants uniques entre processus avant de réutiliser le topic existant. Ne pas mélanger un nouveau topic avec un checkpoint existant. Les identifiants d'un même ordre doivent rester identiques pendant son cycle de vie.

## 11. Organisation des sources et livrables

- `docker-compose.yml`, `Dockerfile` : infrastructure.
- `producer.py`, `inject_late.py` : simulation.
- `notebooks/common.py`, `schemas.py`, `stream_logic.py` : utilitaires.
- `notebooks/p1_cluster.py` à `p6_prod.py` : scripts des six parties.
- `notebooks/p6_read.py` : contrôle des résultats.
- `report/` : captures et pièces du rapport.

Le rendu final doit également comporter le rapport PDF (10 pages maximum selon le sujet), les captures obligatoires et la démonstration de 10 minutes. Les données produites dans MinIO et les checkpoints sont conservés localement et ne doivent pas être confondus avec le code versionné sur GitHub.
