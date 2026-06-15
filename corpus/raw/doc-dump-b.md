# Référence API

## Module `velta`

### `velta.from_source(source) -> Stream`

Crée un flux à partir d'une source. Point d'entrée de toute définition de pipeline.

**Paramètres**
- `source` (`BaseSource`) : instance d'une source concrète.

**Retour** : `Stream`

---

## Classe `Stream`

Représente un flux en cours de définition. Tous les opérateurs retournent un nouveau `Stream` pour permettre l'enchaînement.

### `Stream.map(func) -> Stream`

Applique `func` à chaque message. Opérateur sans état.

**Paramètres**
- `func` (`Callable[[Message], Message]`) : fonction de transformation.

### `Stream.filter(pred) -> Stream`

Conserve uniquement les messages pour lesquels `pred` retourne `True`. Opérateur sans état.

**Paramètres**
- `pred` (`Callable[[Message], bool]`) : prédicat de filtrage.

### `Stream.flat_map(func) -> Stream`

Applique `func` à chaque message et aplatit les résultats. `func` doit retourner une liste de messages. Opérateur sans état.

### `Stream.window(spec) -> WindowedStream`

Groupe les messages en fenêtres temporelles selon `spec`. Opérateur stateful.

**Paramètres**
- `spec` (`WindowSpec`) : spécification de fenêtre (voir `velta.utils`).

**Retour** : `WindowedStream`

### `Stream.key_by(func) -> KeyedStream`

Partitionne le flux par clé. Tous les messages de même clé sont traités par le même opérateur en aval. Opérateur sans état.

### `Stream.to_sink(sink) -> Pipeline`

Termine la définition du flux en branchant un sink. Retourne un `Pipeline` prêt à soumettre au moteur.

**Paramètres**
- `sink` (`BaseSink`) : instance d'un sink concret.

**Retour** : `Pipeline`

---

## Classe `Engine`

### `Engine.__init__(...)`

**Paramètres optionnels**
- `backpressure_policy` (`BackpressurePolicy`) : politique de backpressure globale. Défaut : `BackpressurePolicy.BLOCK`.
- `buffer_capacity` (`int`) : capacité maximale de chaque buffer inter-opérateurs. Défaut : `1000`.
- `checkpoint_interval_s` (`float | None`) : intervalle entre checkpoints en secondes. `None` désactive les checkpoints. Défaut : `None`.
- `scheduler_strategy` (`str`) : stratégie du Scheduler. Valeurs : `"round_robin"`, `"priority"`, `"adaptive"`. Défaut : `"round_robin"`.
- `executor` (`concurrent.futures.Executor | None`) : executor pour les opérateurs CPU-bound. Défaut : `None`.

### `Engine.run(pipeline)`

Démarre l'exécution du pipeline de façon synchrone. Bloque jusqu'à la fin du flux ou jusqu'à un appel à `stop()`.

### `Engine.run_async(pipeline) -> asyncio.Task`

Version asynchrone de `run()`. Retourne une tâche asyncio.

### `Engine.pause()`

Met en pause l'exécution. Les sources cessent d'émettre, les buffers conservent leur contenu.

### `Engine.resume()`

Reprend l'exécution après un `pause()`.

### `Engine.stop()`

Arrête le moteur proprement : draine les buffers, ferme les connexions des connecteurs.

---

## Classe `Message`

Unité de base du flux.

**Attributs**
- `value` : valeur du message (tout type Python sérialisable).
- `timestamp` (`float`) : horodatage Unix en secondes (avec décimales).
- `key` (`str | None`) : clé de partitionnement optionnelle.
- `headers` (`dict[str, str]`) : en-têtes metadata optionnels.

### `Message.replace(**kwargs) -> Message`

Retourne un nouveau `Message` avec les champs spécifiés remplacés. Les champs non spécifiés sont copiés à l'identique.

---

## Enum `BackpressurePolicy`

```python
class BackpressurePolicy(Enum):
    BLOCK = "block"
    DROP_OLDEST = "drop_oldest"
    DROP_NEWEST = "drop_newest"
```

---

## Module `velta.utils`

### `TumblingWindow(duration_s) -> WindowSpec`

Fenêtre non chevauchante de durée fixe.

**Paramètres**
- `duration_s` (`float`) : durée de la fenêtre en secondes.

### `SlidingWindow(duration_s, slide_s) -> WindowSpec`

Fenêtre glissante.

**Paramètres**
- `duration_s` (`float`) : durée de la fenêtre.
- `slide_s` (`float`) : intervalle de déclenchement.

### `SessionWindow(gap_s) -> WindowSpec`

Fenêtre par session, fermée après `gap_s` secondes d'inactivité.

---

## Module `velta.connectors`

| Classe | Type | Description |
|---|---|---|
| `SyntheticSource` | Source | Génère des messages synthétiques à débit configurable. |
| `KafkaSource` | Source | Consomme un topic Kafka. Requiert `velta[kafka]`. |
| `HttpSource` | Source | Ecoute des requêtes HTTP POST entrantes. Requiert `velta[http]`. |
| `FileSource` | Source | Lit un fichier ligne par ligne (une ligne = un message). |
| `ConsoleSink` | Sink | Affiche les messages dans stdout. |
| `FileSink` | Sink | Ecrit les messages dans un fichier JSONL. |
| `KafkaSink` | Sink | Publie les messages dans un topic Kafka. Requiert `velta[kafka]`. |


# Guide de contribution

## Principes généraux

Velta suit une philosophie de contribution minimaliste : chaque modification doit être la plus petite possible tout en restant complète et testée. Les pull requests volumineux sont systématiquement découpés.

## Environnement de développement

```bash
git clone https://github.com/fondation-io/velta
cd velta
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

Le groupe `dev` installe `pytest`, `pytest-asyncio`, `black`, `mypy` et `ruff`.

## Conventions de code

**Formatage** : Black avec la configuration par défaut (ligne max 88 caractères).

**Typage** : toutes les fonctions publiques sont annotées. `mypy --strict` doit passer sans erreur.

**Nommage** :
- Classes : PascalCase (`OperatorGraph`, `KafkaSource`).
- Fonctions et méthodes : snake_case (`run_async`, `key_by`).
- Constantes et valeurs d'enum : MAJUSCULES (`DROP_OLDEST`, `BLOCK`).

**Docstrings** : format Google. Obligatoires pour toutes les classes et méthodes publiques.

## Tests

### Structure des tests

```
tests/
  unit/          -- tests unitaires d'un seul composant isolé
  integration/   -- tests de pipelines complets (sans Kafka/HTTP réels)
  e2e/           -- tests end-to-end avec connecteurs externes (optionnels en CI)
```

### Ecrire un test d'opérateur

Utiliser `TestStream` pour simuler un flux sans démarrer l'Engine complet :

```python
from velta.testing import TestStream

def test_filter_pair():
    result = (
        TestStream([1, 2, 3, 4, 5])
        .filter(lambda msg: msg.value % 2 == 0)
        .collect()
    )
    assert [msg.value for msg in result] == [2, 4]
```

### Ecrire un test d'opérateur stateful (fenêtre)

```python
import asyncio
from velta.testing import TestStream
from velta.utils import TumblingWindow

async def test_tumbling_window():
    result = await (
        TestStream.from_timed([
            (0.0, 1), (1.0, 2), (3.0, 3),  # fenêtre 0-5s
            (6.0, 4), (8.0, 5),              # fenêtre 5-10s
        ])
        .window(TumblingWindow(duration_s=5))
        .map(lambda w: sum(m.value for m in w))
        .collect_async()
    )
    assert result == [6, 9]
```

### Lancer les tests

```bash
# Tests unitaires uniquement
pytest tests/unit

# Tous les tests sauf e2e
pytest tests/unit tests/integration

# Avec couverture
pytest --cov=velta --cov-report=term-missing tests/
```

## Processus de revue

1. Ouvrir une issue avant de commencer un travail non trivial.
2. Créer une branche depuis `main` avec le format `feat/<sujet>` ou `fix/<sujet>`.
3. Pousser la branche et ouvrir une pull request avec une description claire de l'intention (pas seulement du changement).
4. Deux approbations sont requises pour les modifications du moteur (`engine.py`) ; une suffit pour les connecteurs et utilitaires.
5. Les tests CI doivent passer avant tout merge.

## Signaler un problème de performance

Joindre un profil (`cProfile` ou `py-spy`) et un pipeline de reproduction minimal. Les rapports de performance sans données reproductibles sont fermés sans action.
