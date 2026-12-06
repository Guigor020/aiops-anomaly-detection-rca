# 🔍 Approche AIOps pour l'Observabilité des Bases de Données : Détection d'Anomalies & Corrélation Multi-Sources (RCA)

![Python](https://img.shields.io/badge/Python-3.10+-blue.svg)
![Scikit-Learn](https://img.shields.io/badge/Scikit--Learn-Isolation%20Forest-orange.svg)
![OpenTelemetry](https://img.shields.io/badge/OpenTelemetry-Collector-purple.svg)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft-black.svg)
![ClickHouse](https://img.shields.io/badge/ClickHouse-Data%20Lakehouse-yellow.svg)
![Grafana](https://img.shields.io/badge/Grafana-Observability-F46800.svg)

## 📌 Contexte du projet

Les infrastructures IT et Télécoms modernes génèrent un volume massif de données de télémétrie. Les approches de supervision traditionnelles, souvent cloisonnées et basées sur des seuils statiques, peinent à détecter les dérives progressives et génèrent une forte **fatigue des alertes (*Alert Fatigue*)**, allongeant le temps moyen de résolution des incidents (**MTTR**).

Ce projet — réalisé dans le cadre d'un **Mémoire de Fin d'Études en Data Science & Intelligence Artificielle** (Université Mundiapolis) — implémente une **architecture AIOps modulaire en 5 couches** appliquée aux serveurs de bases de données (**MySQL**), combinant :
1. **Unification des données** (métriques système/SGBD + journaux d'erreurs et requêtes lentes).
2. **Détection d'anomalies non supervisée** par *Isolation Forest* avec calibration statistique du seuil.
3. **Corrélation temporelle différée** pour qualifier automatiquement la cause racine probable (**RCA**).

---

## 🏗️ Architecture Technique (5 Couches)

![Architecture Globale](docs/architecture_5_couches.png)

| Couche | Technologie | Rôle dans le pipeline |
| :--- | :--- | :--- |
| **1. Collecte & Standardisation** | **OpenTelemetry Collector** | Collecte unifiée (`mysql`, `hostmetrics`, `filelog` slow/error logs) au format **OTLP/JSON** toutes les 30s. |
| **2. Streaming** | **Apache Kafka (KRaft)** | Bus d'événements sans ZooKeeper (`aiops-metrics`, `aiops-logs`) assurant le *backpressure management*. |
| **3. Stockage (Lakehouse)** | **ClickHouse** | Stockage orienté colonnes (`MergeTree`) centralisant séries temporelles et logs dans un référentiel unique (`aiops`). |
| **4. Intelligence & RCA** | **Python, Pandas, Scikit-Learn** | Pré-traitement temps réel, inférence **Isolation Forest** (`inference.py`) et corrélation différée (`correlation.py`). |
| **5. Visualisation & Alerting** | **Grafana + MS Teams** | Superposition des anomalies par annotations de régions, *drill-down* vers les logs et alerting par Webhook. |

---

## 🧠 Méthodologie Data Science & MLOps

### 1. Feature Engineering & Encodage Temporel
* **Sélection métier :** 12 métriques à haute valeur prédictive (4 indicateurs système + 8 indicateurs MySQL : *buffer pool*, *row lock waits*, *tmp disk tables*, lectures/écritures, *threads*, etc.).
* **Stationnarisation des compteurs :** Différenciation temporelle (`.diff()`) sur les compteurs cumulatifs pour isoler la charge instantanée sur chaque fenêtre de 30 secondes.
* **Encodage cyclique de l'heure :** Transformation trigonométrique (`hour_sin`, `hour_cos`) permettant au modèle d'intégrer les cycles diurnes (heures pleines / heures creuses) sans discontinuité à minuit.

### 2. Modélisation Non Supervisée & Calibration Statistique
* **Algorithme :** `IsolationForest` (`n_estimators=100`, `max_samples=512`, `contamination=0.01`, `random_state=42`).
* **Baseline saine :** Entraînement sur **5 786 vecteurs** (~48h de trafic nominal simulé via *Sysbench OLTP*).
* **Seuil critique sans biais :** Fixé statistiquement sur le score minimal observé sur la baseline saine ($S_c = -0.0753$) afin d'éliminer les fausses alertes tout en préservant une sensibilité maximale.

### 3. Corrélation Temporelle Différée (RCA)
Pour résoudre le paradoxe chronologique lié à l'asynchronie entre métriques et logs, le module `correlation.py` applique :
* **Une période de grâce et de regroupement de 10 minutes (600s)** pour fusionner les alertes consécutives en un amas d'incident unique (anti-*flapping*).
* **Une fenêtre d'investigation glissante $[T - 5\text{ min}, T + 5\text{ min}]$** sur `aiops.logs` qualifiant automatiquement chaque incident :
  * 🔴 **État `1` (Cause Base de Données) :** Corrélation positive avec des logs d'erreurs ou requêtes lentes + génération d'un lien de *drill-down* contextuel.
  * 🟠 **État `-1` (Cause Infrastructure / Signal silencieux) :** Déviation avérée des métriques sans trace applicative dans le SGBD.
  * ⚪ **État `0` (En attente) :** Anomalie nouvellement détectée en cours d'observation.

---

## 📊 Résultats Expérimentaux

Évaluation réalisée sur un jeu de test de **2 659 observations** incluant deux scénarios d'injection de charge critique (*Sysbench* à 64 et 128 threads) :

| Métrique | Seuil brut (`0.0`) | Seuil calibré (`-0.0753`) | Gain |
| :--- | :---: | :---: | :---: |
| **Vrais Positifs (VP)** | 14 | **14** | 100 % des incidents détectés |
| **Faux Positifs (FP)** | 61 | **1** | **-98,4 % de bruit opérationnel** |
| **Précision** | 18,67 % | **93,33 %** | **+74,66 pts** |
| **Rappel (Recall)** | 100,00 % | **100,00 %** | Aucun incident manqué (`FN = 0`) |
| **Score $F_1$** | 31,46 % | **96,55 %** | **+65,09 pts** |
| **ROC-AUC** | 0,999 | **0,999** | Séparabilité quasi parfaite |

* **Performance MLOps :** Latence moyenne d'inférence de **15,32 ms** (soit **0,051 %** du cycle de 30s) et empreinte mémoire du modèle de **1,78 Mo**.

![Restitution Grafana et RCA](docs/grafana_rca_demo.png)

---

## 🚀 Installation & Démarrage Rapide

### Prérequis
* Docker / Podman & `docker-compose`
* Python 3.10+
* Instance MySQL cible (avec `slow_query_log` activé)

### 1. Lancer l'infrastructure (Kafka, ClickHouse, Grafana)
```bash
docker-compose up -d
