# Kafka Streams Real-Time Analytics avec Spring Cloud Stream

## 📋 Description du Projet

Ce projet démontre l'utilisation de **Kafka Streams** avec **Spring Cloud Stream** pour créer un système d'analyse en temps réel des événements de pages web. Il permet de compter et visualiser le nombre d'accès aux pages (P1, P2) dans des fenêtres temporelles de 5 secondes.

## 🏗️ Architecture

Le projet utilise les composants suivants :
- **Spring Boot** - Framework principal
- **Spring Cloud Stream** - Abstraction pour Kafka
- **Kafka Streams** - Traitement de flux
- **SmoothieCharts** - Visualisation en temps réel

## 📁 Structure du Projet

```
src/main/java/com/example/authentication/kafkaspringcloudstream/
├── controllers/
│   └── PageEventControllers.java    # Contrôleurs REST
├── events/
│   └── PageEvent.java               # Modèle d'événement
└── handlers/
    └── PageEventHandler.java        # Handlers Kafka Streams

src/main/resources/
├── application.properties           # Configuration Spring
└── static/
    └── index.html                   # Interface de visualisation
```

## 🔧 Configuration

### application.properties

```properties
spring.application.name=kafka-spring-cloud-stream
server.port=8080

# Configuration des bindings Kafka
spring.cloud.stream.bindings.pageEventConsumer-in-0.destination=T2
spring.cloud.stream.bindings.pageEventSupplier-out-0.destination=T3
spring.cloud.stream.bindings.kStream-in-0.destination=T3
spring.cloud.stream.bindings.kStream-out-0.destination=T4

# Définition des fonctions
spring.cloud.function.definition=pageEventConsumer;pageEventSupplier;kStream

# Configuration du producteur
spring.cloud.stream.bindings.pageEventSupplier-out-0.producer.poller.fixed-delay=200

# Configuration Kafka Streams
spring.cloud.stream.kafka.streams.binder.configuration.commit.interval.ms=1000
```

## 🚀 Fonctionnalités

### 1. **PageEventHandler** - Traitement des Événements

#### Consumer (pageEventConsumer)
Consomme les événements du topic `T2` et les affiche dans la console.

#### Supplier (pageEventSupplier)
Produit automatiquement des événements aléatoires toutes les 200ms vers le topic `T3`.

#### Stream Processor (kStream)
- Lit les événements du topic `T3`
- Groupe par nom de page (P1, P2)
- Compte les événements dans des fenêtres de 5 secondes
- Envoie les résultats vers le topic `T4`

### 2. **PageEventControllers** - API REST

#### Endpoint `/publish`
```http
GET /publish?name=P1&topic=T2
```
Publie manuellement un événement vers un topic spécifique.

**Réponse :**
```json
{
  "name": "P1",
  "user": "U1",
  "date": "2025-12-08T17:15:57.969Z",
  "duration": 9675
}
```

#### Endpoint `/analytics`
```http
GET /analytics
```
Retourne un flux SSE (Server-Sent Events) avec les statistiques en temps réel.

**Format :**
```
data:{"P1":12,"P2":5}
data:{"P1":15,"P2":7}
data:{"P1":1,"P2":2}
```

### 3. **Interface de Visualisation** - index.html

Affiche un graphique en temps réel montrant l'évolution du nombre d'événements par page.

## 📊 Screenshots

### 1. Graphique en Temps Réel
![Graphique Analytics](screens/analytics-chart.png)
*Visualisation en temps réel des événements P1 (rouge) et P2 (vert) avec SmoothieCharts*

### 2. Console Kafka - Topics T4
![Console Kafka T4](screens/kafka-console-t4.png)
*Affichage des événements traités dans le topic T4 avec les compteurs*

### 3. Publication Manuelle d'Événements
![Publication d'événements](screens/publish-endpoint.png)
*Endpoint REST pour publier manuellement des événements*

### 4. Console Kafka - Topics T2
![Console Kafka T2](screens/kafka-console-t2.png)
*Flux d'événements JSON consommés depuis le topic T2*

### 5. Flux Analytics en Temps Réel
![Analytics Stream](screens/analytics-stream.png)
*Données SSE affichant les compteurs agrégés par fenêtre temporelle*

## 🛠️ Installation et Démarrage

### Prérequis
- Java 21
- Docker & Docker Compose
- Maven

### 1. Démarrer Kafka avec Docker

```bash
docker-compose up -d
```

**docker-compose.yml :**
```yaml
version: '3'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:latest
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000

  broker:
    image: confluentinc/cp-kafka:latest
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
```

### 2. Compiler et Démarrer l'Application

```bash
mvn clean install
mvn spring-boot:run
```

### 3. Accéder à l'Interface

Ouvrez votre navigateur à l'adresse :
```
http://localhost:8080/index.html
```

## 🧪 Tests

### Test du Consumer Kafka

```bash
docker exec --interactive --tty broker kafka-console-consumer \
  --bootstrap-server broker:9092 \
  --topic T4 \
  --property print.key=true \
  --property print.value=true \
  --property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer \
  --property value.deserializer=org.apache.kafka.common.serialization.LongDeserializer
```

### Test du Producer Kafka

```bash
docker exec --interactive --tty broker kafka-console-producer \
  --bootstrap-server broker:9092 \
  --topic T2
```

### Test de Publication via API

```bash
# Publier vers T2
curl "http://localhost:8080/publish?name=P1&topic=T2"

# Publier vers T3
curl "http://localhost:8080/publish?name=P2&topic=T3"
```

## 📈 Concepts Kafka Streams Utilisés

### Fenêtres Temporelles (Time Windows)
```java
.windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(5)))
```
Les événements sont agrégés dans des fenêtres glissantes de 5 secondes.

### Agrégation (Count)
```java
.count(Materialized.as("count-store"))
```
Compte le nombre d'événements par clé dans chaque fenêtre.

### State Store Queryable
```java
ReadOnlyWindowStore<String, Long> windowStore = 
    interactiveQueryService.getQueryableStore("count-store", 
        QueryableStoreTypes.windowStore());
```
Permet d'interroger l'état des agrégations en temps réel.

## 🔍 Flux de Données

```
1. pageEventSupplier → T3 (génération automatique toutes les 200ms)
2. T3 → kStream → T4 (traitement et agrégation)
3. count-store (state store) → /analytics endpoint
4. /analytics → Client Web (SSE) → SmoothieCharts
```

## 📝 Modèle de Données

### PageEvent
```java
public record PageEvent (
    String name,      // Nom de la page (P1, P2)
    String user,      // Utilisateur (U1, U2)
    Date date,        // Date de l'événement
    long duration     // Durée en millisecondes
) {}
```

## 🐛 Dépannage

### Erreur "TimeWindows.of() not found"
Si vous rencontrez cette erreur, utilisez `TimeWindows.ofSizeWithNoGrace()` au lieu de `TimeWindows.of()` (versions Kafka 3.0+).

### Les données ne s'affichent pas
- Vérifiez que Kafka est démarré : `docker ps`
- Vérifiez les logs de l'application
- Vérifiez que les topics existent :
  ```bash
  docker exec broker kafka-topics --list --bootstrap-server localhost:9092
  ```
