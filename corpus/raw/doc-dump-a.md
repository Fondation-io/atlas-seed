# Architecture de Velta

## Vue d'ensemble

Velta est organisé autour de quatre couches principales :

```
[ Sources ]  -->  [ OperatorGraph ]  -->  [ Sinks ]
                        |
                   [ Engine ]
                        |
               [ Scheduler / Buffer ]
```

Les sources produisent des messages, le graphe d'opérateurs les transforme, les sinks les consomment. Le moteur orchestre l'ensemble. Cette séparation des responsabilités garantit que les opérateurs restent purs (sans effet de bord sur l'infrastructure) et testables isolément.

---

## Composants principaux

### Engine

L'`Engine` est le composant central. Il est responsable de :
- recevoir un `Pipeline` déclaratif et le compiler en `OperatorGraph` ;
- démarrer et arrêter la boucle d'événements (`asyncio` par défaut) ;
- piloter le `Scheduler` pour l'ordonnancement des opérateurs ;
- appliquer la `BackpressurePolicy` quand un buffer atteint son seuil ;
- déclencher et restaurer les checkpoints.

L'Engine expose une interface simple : `run(pipeline)`, `pause()`, `resume()`, `stop()`.

### OperatorGraph

L'`OperatorGraph` est un graphe orienté acyclique (DAG) dont les noeuds sont des opérateurs et les arêtes sont des flux (buffers). Il est construit par le compilateur de pipeline à partir de la définition déclarative.

Le graphe est topologiquement trié avant exécution. Les opérateurs sans dépendance sont éligibles à l'exécution parallèle.

### Scheduler

Le `Scheduler` décide quel opérateur exécuter à chaque tick. Il implémente une stratégie de priorité configurable :
- **Round-robin** (par défaut) : chaque opérateur reçoit un slot de temps égal.
- **Priorité statique** : certains opérateurs (ex : fenêtres proches d'expiration) sont favorisés.
- **Adaptatif** : le scheduler ajuste les priorités en fonction de la profondeur des buffers amont.

### Buffer

Chaque arête du graphe est matérialisée par un `Buffer` (file FIFO bornée). Sa capacité est configurable par arête. Quand un buffer est plein, l'opérateur producteur est bloqué ou la politique de drop s'applique, selon la `BackpressurePolicy` configurée.

### BackpressurePolicy

Trois politiques prêtes à l'emploi :
- `BLOCK` : l'opérateur amont se bloque jusqu'à ce qu'une place se libère dans le buffer.
- `DROP_OLDEST` : le message le plus ancien du buffer est supprimé pour faire de la place.
- `DROP_NEWEST` : le message entrant est ignoré si le buffer est plein.

La politique peut être définie globalement ou par arête du graphe.

---

## Cycle de vie d'un pipeline

1. **Définition** : l'utilisateur enchaîne des opérateurs via l'API fluent (`stream.map(...).filter(...).to_sink(...)`).
2. **Compilation** : l'Engine traduit la définition en `OperatorGraph` et alloue les buffers.
3. **Démarrage** : les sources commencent à émettre, le Scheduler démarre la boucle.
4. **Exécution** : chaque tick, le Scheduler sélectionne un opérateur éligible, lui fait consommer un batch de messages depuis son buffer d'entrée et produit des messages dans son buffer de sortie.
5. **Checkpoint** : à intervalle configurable, l'Engine demande à tous les opérateurs stateful de sérialiser leur état.
6. **Arrêt** : les sources signalent la fin du flux (`EOS`), les opérateurs drainent leurs buffers, les sinks ferment leurs connexions.

---

## Décisions de conception notables

**Séparation définition / exécution.** Le pipeline est une structure de données immuable ; l'Engine est la seule entité qui l'exécute. Cela facilite la sérialisation, le test et la visualisation du graphe.

**Asyncio comme boucle d'événements par défaut.** Les I/O des connecteurs sont non bloquantes. Les opérateurs CPU-bound peuvent opter pour un executor threadpool via la configuration de l'Engine.

**Watermarks explicites.** Chaque source est responsable d'émettre des watermarks. Velta ne les infère pas automatiquement, ce qui évite des comportements surprenants sur des sources à faible débit.

**Checkpoints optionnels.** Pour les pipelines sans état, le mécanisme de checkpoint est désactivé par défaut afin de ne pas pénaliser les performances.


# Concepts fondamentaux de Velta

Ce glossaire définit les termes utilisés dans toute la documentation et le code source de Velta. En cas de doute sur un terme, se référer à cette page en priorité.

---

## Flux (Stream)

Un flux est une séquence ordonnée et potentiellement infinie de messages. Chaque message possède un horodatage, une clé optionnelle et une valeur. Dans Velta, un flux est l'unité de base sur laquelle s'appliquent les opérateurs.

Un flux peut être borné (taille finie, représentant un lot) ou non borné (émission continue). Velta traite les deux uniformément via la même API.

## Source

Une source est un composant qui produit des messages et les injecte dans un flux. Une source peut être active (elle émet de façon autonome, par exemple en lisant depuis Kafka) ou passive (elle émet sur sollicitation, par exemple un générateur synthétique).

## Sink

Un sink est un composant qui consomme des messages en sortie d'un pipeline et les envoie vers une destination extérieure : base de données, fichier, API, ou autre système de messagerie. Un sink est le terminal d'un pipeline ; il ne produit pas de nouveau flux.

## Opérateur (Operator)

Un opérateur est une transformation appliquée à un flux pour produire un nouveau flux. Les opérateurs sont sans état (stateless) ou avec état (stateful). Exemples d'opérateurs sans état : `map`, `filter`, `flatMap`. Exemples d'opérateurs avec état : `window`, `groupBy`, `join`.

Les opérateurs sont enchaînables. Velta représente leur enchaînement sous forme de graphe orienté acyclique (DAG).

## Pipeline

Un pipeline est un graphe d'opérateurs reliant une ou plusieurs sources à un ou plusieurs sinks. Il est défini de façon déclarative puis soumis au moteur pour exécution.

## Moteur (Engine)

Le moteur est le composant central de Velta. Il reçoit un pipeline, planifie l'exécution de chaque opérateur, gère le cycle de vie des ressources et applique la politique de backpressure. Un moteur est associé à une boucle d'événements unique.

## Fenêtre temporelle (Window)

Une fenêtre est un sous-ensemble borné d'un flux non borné, délimité dans le temps. Velta supporte trois types de fenêtres :

- **Fenêtre glissante** : durée fixe, déclenchée à intervalle régulier (ex : toutes les 10 secondes sur les 60 dernières secondes).
- **Fenêtre tumbling** : durée fixe, non chevauchante (ex : toutes les minutes, sans overlap).
- **Fenêtre par session** : fermée après une période d'inactivité définie.

Les opérateurs avec état qui travaillent sur des fenêtres sont appelés opérateurs fenêtrés.

## Backpressure

La backpressure est le mécanisme par lequel un composant aval (opérateur ou sink) signale à un composant amont qu'il est saturé et qu'il ne peut pas absorber de nouveaux messages. Velta applique une politique de backpressure configurable à chaque opérateur : blocage, abandon (drop), ou mise en tampon avec seuil.

## Buffer

Un buffer est une file d'attente intermédiaire entre deux opérateurs. Sa taille maximale est configurable. Quand le buffer est plein, la politique de backpressure entre en jeu.

## Watermark

Un watermark est un marqueur temporel qui progresse dans le flux et indique que tous les messages dont l'horodatage est inférieur au watermark ont été reçus. Il permet aux opérateurs fenêtrés de décider quand une fenêtre est fermée, même en présence de messages en retard.

## Checkpoint

Un checkpoint est un instantané cohérent de l'état interne de tous les opérateurs stateful d'un pipeline. Il est utilisé pour la reprise sur panne : en cas d'arrêt non planifié, le moteur reprend l'exécution depuis le dernier checkpoint valide.

## Graphe d'opérateurs (OperatorGraph)

Structure de données interne du moteur. Elle représente le pipeline sous forme de noeud (opérateurs) et d'arêtes (flux). Le moteur parcourt ce graphe pour planifier l'exécution et propager la backpressure.


# Guide de démarrage rapide

## Prérequis

- Python 3.10 ou supérieur
- pip ou uv

## Installation

```bash
pip install velta
```

Pour les connecteurs optionnels (Kafka, HTTP) :

```bash
pip install "velta[kafka,http]"
```

## Premier pipeline : transformation de flux

Voici le pipeline le plus simple possible : une source synthétique qui émet des nombres entiers, un opérateur de filtrage, un opérateur de transformation, et un sink console.

```python
import velta
from velta.connectors import SyntheticSource, ConsoleSink

# Définition du pipeline
pipeline = (
    velta.from_source(SyntheticSource(rate=10, count=100))
    .filter(lambda msg: msg.value % 2 == 0)
    .map(lambda msg: msg.replace(value=msg.value * 2))
    .to_sink(ConsoleSink())
)

# Exécution
engine = velta.Engine()
engine.run(pipeline)
```

La source émet 100 entiers à la cadence de 10 messages par seconde. Le filtre ne conserve que les nombres pairs. La transformation les double. Le sink les affiche dans la console.

## Pipeline avec fenêtres temporelles

Cet exemple agrège les messages par fenêtres de 5 secondes non chevauchantes (tumbling) et calcule la somme des valeurs dans chaque fenêtre.

```python
import velta
from velta.connectors import SyntheticSource, ConsoleSink
from velta.utils import TumblingWindow

pipeline = (
    velta.from_source(SyntheticSource(rate=20))
    .window(TumblingWindow(duration_s=5))
    .map(lambda window: sum(msg.value for msg in window))
    .to_sink(ConsoleSink(prefix="Somme 5s :"))
)

engine = velta.Engine(checkpoint_interval_s=30)
engine.run(pipeline)
```

## Configuration de la backpressure

Par défaut, la politique est `BLOCK`. Pour passer en mode `DROP_OLDEST` avec un buffer de 500 messages :

```python
from velta import Engine, BackpressurePolicy

engine = Engine(
    backpressure_policy=BackpressurePolicy.DROP_OLDEST,
    buffer_capacity=500
)
```

## Lecture depuis Kafka

```python
from velta.connectors import KafkaSource, FileSink

pipeline = (
    velta.from_source(KafkaSource(
        brokers=["localhost:9092"],
        topic="events",
        group_id="velta-demo"
    ))
    .filter(lambda msg: msg.value.get("type") == "click")
    .to_sink(FileSink(path="/tmp/clicks.jsonl"))
)

velta.Engine().run(pipeline)
```

## Prochaines étapes

- Lire `docs/concepts.md` pour comprendre tous les termes utilisés ici.
- Consulter `docs/api-reference.md` pour la liste complète des opérateurs et connecteurs.
- Explorer `code/engine.py` pour comprendre comment le moteur exécute votre pipeline.
