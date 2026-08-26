# KAFKA — Exercices 1 à 5

Pipeline météo temps réel construit avec **Apache Kafka 3.9** (mode KRaft, sans
ZooKeeper) et **Spark Structured Streaming 3.5**, en réponse aux exercices 1 à 5
du sujet [`KAFKA.pdf`](KAFKA.pdf).

## Rendu

Le rendu est le notebook **[`notebooks/KAFKA_exercices_1_a_5.ipynb`](notebooks/KAFKA_exercices_1_a_5.ipynb)**.
Il rappelle chaque énoncé, contient tout le code et **conserve les sorties d'une
exécution réelle** de bout en bout (données Open-Meteo authentiques).

Les scripts de `src/` sont les mêmes traitements sous forme d'exécutables en
ligne de commande — les exercices 2 et 3 demandent explicitement un *script*
prenant un topic / une latitude-longitude « en argument », ce qu'une cellule de
notebook ne peut pas faire. Le notebook les invoque pour le démontrer.

## Le pipeline

```
                  ┌──────────────────────┐
  Open-Meteo ────▶│ Ex.3  current_weather│──┐
  (API HTTP)      │      (producteur)    │  │
                  └──────────────────────┘  │
                  ┌──────────────────────┐  │   ┌──────────────────┐
  Ex.1  hello ───▶│                      │  └──▶│  weather_stream  │
        producer  └──────────────────────┘      └────────┬─────────┘
                                                         │
                                        Ex.4  Spark Structured Streaming
                                        (normalisation + niveaux d'alerte)
                                                         │
                                                ┌────────▼──────────────┐
                                                │ weather_transformed   │
                                                └────────┬──────────────┘
                                                         │
                                        Ex.5  Spark — fenêtres glissantes
                                        (compte d'alertes, min/moy/max)
                                                         │
                                                ┌────────▼──────────────┐
                                                │  weather_aggregates   │
                                                └───────────────────────┘

  Ex.2  consommateur générique ──▶ branché sur n'importe lequel de ces topics
```

## Contenu

| Fichier | Exercice |
|---|---|
| `notebooks/KAFKA_exercices_1_a_5.ipynb` | **rendu complet, exercices 1 à 5** |
| `src/exercice1_hello_producer.py` | 1 — création du topic `weather_stream` + message statique |
| `src/exercice2_consumer.py` | 2 — consommateur générique, topic en argument |
| `src/exercice3_current_weather_producer.py` | 3 — producteur `current_weather` (Open-Meteo) |
| `src/exercice4_weather_transform.py` | 4 — transformation Spark + niveaux d'alerte |
| `src/exercice5_weather_aggregates.py` | 5 — agrégats sur fenêtres glissantes |
| `src/common.py` | constantes et helpers partagés |
| `scripts/kafka_up.sh` / `kafka_down.sh` | démarrage / arrêt du broker KRaft |
| `scripts/run_spark.sh` | `spark-submit` avec le connecteur Kafka |

## Démarrage rapide

```bash
python3.11 -m venv .venv
.venv/bin/pip install -r requirements.txt

# Télécharge Kafka au premier lancement (~120 Mo), formate KRaft, démarre le broker
./scripts/kafka_up.sh

.venv/bin/jupyter lab notebooks/KAFKA_exercices_1_a_5.ipynb
```

Puis « Run All ». Le notebook démarre le broker lui-même s'il ne tourne pas.

### En ligne de commande

```bash
# Exercice 1 — topic + message statique
.venv/bin/python src/exercice1_hello_producer.py

# Exercice 2 — consommateur, topic en argument
.venv/bin/python src/exercice2_consumer.py weather_stream --from-beginning

# Exercice 3 — producteur météo, lat/lon en arguments
.venv/bin/python src/exercice3_current_weather_producer.py \
    --lat 48.8566 --lon 2.3522 --city Paris --country France --interval 15

# Exercice 4 — weather_stream -> weather_transformed
./scripts/run_spark.sh src/exercice4_weather_transform.py --console

# Exercice 5 — agrégats fenêtrés sur weather_transformed
./scripts/run_spark.sh src/exercice5_weather_aggregates.py \
    --window "5 minutes" --slide "1 minute" --sink both
```

## Choix d'implémentation

**Unités.** Open-Meteo renvoie `windspeed` en **km/h**, alors que les seuils de
l'exercice 4 sont en **m/s**. Le producteur publie la valeur brute accompagnée
de son unité (`windspeed_unit`) ; la conversion est faite côté Spark. C'est le
sens de la consigne « `temperature` et `windspeed` transformés si nécessaire » :
le producteur reste fidèle à la source, la normalisation appartient à la couche
de traitement.

**Bornes des seuils.** « Vent faible < 10 / modéré 10–20 / fort > 20 » se lit
comme des intervalles fermés : 10 et 20 m/s tombent tous deux dans `level_1`.
Même lecture pour la chaleur (25 et 35 °C → `level_1`).

**Colonne temporelle des fenêtres.** Open-Meteo arrondit
`current_weather.time` au quart d'heure : plusieurs relevés consécutifs d'une
même ville portent le même `event_time`. Le message transporte donc aussi
`ingested_at`, l'horodatage d'ingestion, sur lequel l'exercice 5 fenêtre par
défaut pour que le glissement soit observable. `event_time` reste disponible via
`--time-column event_time`.

**`city` / `country` dès l'exercice 3.** Ces champs sont optionnels dans le
producteur mais nécessaires au « nombre total d'alertes par ville ou pays »
demandé à l'exercice 5. L'exercice 6 les remplira automatiquement via l'API de
géocodage.

**KRaft plutôt que ZooKeeper.** Kafka 3.9 fonctionne en mono-nœud sans
ZooKeeper : un seul processus à gérer.

## Environnement

Python 3.11 · kafka-python 3.0.11 · pyspark 3.5.3 · Java 21 · Kafka 3.9.0 (Scala 2.13).

pyspark 3.5.3 étant compilé avec Scala 2.12, le connecteur Kafka pour Spark est
`org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3`.
