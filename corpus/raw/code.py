"""
Moteur de flux Velta (Engine).

Ce module est le composant central de Velta. Il compile un Pipeline déclaratif
en OperatorGraph, orchestre l'exécution via le Scheduler et applique la politique
de backpressure sur chaque Buffer.

Classes principales :
    Engine           -- point d'entrée public pour l'exécution d'un pipeline.
    OperatorGraph    -- DAG interne représentant le pipeline compilé.
    Scheduler        -- ordonnancement des opérateurs à chaque tick.
    BackpressurePolicy -- enum des politiques de gestion de saturation.
"""

from __future__ import annotations

import asyncio
import enum
import logging
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Callable, Deque, Dict, List, Optional

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Types de base
# ---------------------------------------------------------------------------


@dataclass
class Message:
    """Unité élémentaire du flux.

    Attributes:
        value: Valeur portée par le message. Tout objet Python sérialisable.
        timestamp: Horodatage Unix (secondes, décimales autorisées).
        key: Clé de partitionnement optionnelle.
        headers: Métadonnées arbitraires sous forme de paires clé/valeur.
    """

    value: object
    timestamp: float = field(default_factory=time.time)
    key: Optional[str] = None
    headers: Dict[str, str] = field(default_factory=dict)

    def replace(self, **kwargs) -> "Message":
        """Retourne une copie du message avec les champs spécifiés remplacés."""
        return Message(
            value=kwargs.get("value", self.value),
            timestamp=kwargs.get("timestamp", self.timestamp),
            key=kwargs.get("key", self.key),
            headers=kwargs.get("headers", self.headers),
        )


class BackpressurePolicy(enum.Enum):
    """Politique appliquée quand un Buffer atteint sa capacité maximale.

    BLOCK       -- l'opérateur producteur est suspendu jusqu'à libération de place.
    DROP_OLDEST -- le message le plus ancien du buffer est supprimé.
    DROP_NEWEST -- le message entrant est ignoré.
    """

    BLOCK = "block"
    DROP_OLDEST = "drop_oldest"
    DROP_NEWEST = "drop_newest"


# ---------------------------------------------------------------------------
# Buffer
# ---------------------------------------------------------------------------


class Buffer:
    """File FIFO bornée entre deux noeuds du graphe d'opérateurs.

    Chaque arête de l'OperatorGraph est matérialisée par un Buffer.
    Quand la capacité est atteinte, la BackpressurePolicy décide du comportement.

    Args:
        capacity: Nombre maximal de messages acceptés simultanément.
        policy: Politique de backpressure à appliquer.
    """

    def __init__(
        self,
        capacity: int = 1000,
        policy: BackpressurePolicy = BackpressurePolicy.BLOCK,
    ) -> None:
        self.capacity = capacity
        self.policy = policy
        self._queue: Deque[Message] = deque()
        self._event = asyncio.Event()

    @property
    def size(self) -> int:
        return len(self._queue)

    @property
    def is_full(self) -> bool:
        return self.size >= self.capacity

    async def put(self, msg: Message) -> None:
        """Insère un message dans le buffer selon la politique de backpressure."""
        if not self.is_full:
            self._queue.append(msg)
            self._event.set()
            return

        if self.policy == BackpressurePolicy.BLOCK:
            while self.is_full:
                self._event.clear()
                await self._event.wait()
            self._queue.append(msg)
            self._event.set()

        elif self.policy == BackpressurePolicy.DROP_OLDEST:
            logger.debug("Buffer plein -- suppression du message le plus ancien.")
            self._queue.popleft()
            self._queue.append(msg)

        elif self.policy == BackpressurePolicy.DROP_NEWEST:
            logger.debug("Buffer plein -- message entrant ignoré.")

    async def get(self) -> Message:
        """Retire et retourne le message le plus ancien. Attend si le buffer est vide."""
        while not self._queue:
            self._event.clear()
            await self._event.wait()
        msg = self._queue.popleft()
        self._event.set()
        return msg


# ---------------------------------------------------------------------------
# OperatorGraph
# ---------------------------------------------------------------------------


@dataclass
class OperatorNode:
    """Noeud du graphe représentant un opérateur.

    Attributes:
        name: Identifiant lisible de l'opérateur.
        func: Fonction de transformation appliquée à chaque message.
        input_buffer: Buffer d'entrée (None pour les sources).
        output_buffer: Buffer de sortie (None pour les sinks).
        stateful: Indique si l'opérateur possède un état interne à checkpointer.
    """

    name: str
    func: Callable
    input_buffer: Optional[Buffer] = None
    output_buffer: Optional[Buffer] = None
    stateful: bool = False


class OperatorGraph:
    """DAG interne compilé à partir d'un Pipeline déclaratif.

    Le graphe est construit une seule fois lors du démarrage de l'Engine.
    Il est immuable pendant l'exécution.

    Attributes:
        nodes: Liste ordonnée topologiquement des noeuds.
        source_node: Noeud racine (la source du flux).
        sink_node: Noeud terminal (le sink).
    """

    def __init__(self) -> None:
        self.nodes: List[OperatorNode] = []
        self.source_node: Optional[OperatorNode] = None
        self.sink_node: Optional[OperatorNode] = None

    def add_node(self, node: OperatorNode) -> None:
        """Ajoute un noeud au graphe. Les noeuds doivent être ajoutés dans l'ordre topologique."""
        self.nodes.append(node)
        if node.input_buffer is None:
            self.source_node = node
        if node.output_buffer is None:
            self.sink_node = node

    def stateful_nodes(self) -> List[OperatorNode]:
        """Retourne tous les noeuds marqués comme stateful (pour les checkpoints)."""
        return [n for n in self.nodes if n.stateful]


# ---------------------------------------------------------------------------
# Scheduler
# ---------------------------------------------------------------------------


class Scheduler:
    """Ordonnanceur des opérateurs du graphe.

    A chaque tick, le Scheduler choisit quel opérateur exécuter en priorité.
    La stratégie "round_robin" est appliquée par défaut ; "adaptive" tient compte
    de la profondeur des buffers pour favoriser les opérateurs dont l'entrée déborde.

    Args:
        strategy: Nom de la stratégie ("round_robin", "priority", "adaptive").
    """

    STRATEGIES = ("round_robin", "priority", "adaptive")

    def __init__(self, strategy: str = "round_robin") -> None:
        if strategy not in self.STRATEGIES:
            raise ValueError(f"Stratégie inconnue : {strategy!r}. Valeurs acceptées : {self.STRATEGIES}")
        self.strategy = strategy
        self._index = 0

    def next_node(self, nodes: List[OperatorNode]) -> Optional[OperatorNode]:
        """Retourne le prochain noeud à exécuter selon la stratégie configurée."""
        eligible = [n for n in nodes if n.input_buffer and n.input_buffer.size > 0]
        if not eligible:
            return None

        if self.strategy == "round_robin":
            node = eligible[self._index % len(eligible)]
            self._index += 1
            return node

        if self.strategy in ("priority", "adaptive"):
            # Favoriser l'opérateur dont le buffer d'entrée est le plus plein.
            return max(eligible, key=lambda n: n.input_buffer.size)  # type: ignore[union-attr]

        return eligible[0]


# ---------------------------------------------------------------------------
# Engine
# ---------------------------------------------------------------------------


class Engine:
    """Moteur d'exécution principal de Velta.

    L'Engine reçoit un OperatorGraph compilé (ou un Pipeline déclaratif via
    `run()`), démarre la boucle asyncio et orchestre l'exécution tick par tick.

    Args:
        backpressure_policy: Politique de backpressure globale.
        buffer_capacity: Capacité par défaut de chaque Buffer.
        checkpoint_interval_s: Intervalle de checkpoint en secondes. None = désactivé.
        scheduler_strategy: Stratégie d'ordonnancement du Scheduler.
    """

    def __init__(
        self,
        backpressure_policy: BackpressurePolicy = BackpressurePolicy.BLOCK,
        buffer_capacity: int = 1000,
        checkpoint_interval_s: Optional[float] = None,
        scheduler_strategy: str = "round_robin",
    ) -> None:
        self.backpressure_policy = backpressure_policy
        self.buffer_capacity = buffer_capacity
        self.checkpoint_interval_s = checkpoint_interval_s
        self._scheduler = Scheduler(strategy=scheduler_strategy)
        self._graph: Optional[OperatorGraph] = None
        self._running = False
        self._paused = False
        self._last_checkpoint = 0.0

    def run(self, graph: OperatorGraph) -> None:
        """Démarre l'exécution du graphe de façon synchrone (bloquant)."""
        asyncio.run(self.run_async(graph))

    async def run_async(self, graph: OperatorGraph) -> None:
        """Démarre l'exécution du graphe de façon asynchrone."""
        self._graph = graph
        self._running = True
        logger.info("Engine démarré. %d noeuds dans le graphe.", len(graph.nodes))
        try:
            await self._loop()
        finally:
            self._running = False
            logger.info("Engine arrêté.")

    async def _loop(self) -> None:
        """Boucle principale : sélectionne et exécute les opérateurs à chaque tick."""
        assert self._graph is not None
        while self._running:
            if self._paused:
                await asyncio.sleep(0.01)
                continue

            node = self._scheduler.next_node(self._graph.nodes)
            if node is None:
                await asyncio.sleep(0.001)
                continue

            msg = await node.input_buffer.get()  # type: ignore[union-attr]
            result = node.func(msg)

            if node.output_buffer is not None and result is not None:
                if isinstance(result, list):
                    for r in result:
                        await node.output_buffer.put(r)
                else:
                    await node.output_buffer.put(result)

            if self._should_checkpoint():
                await self._checkpoint()

    def _should_checkpoint(self) -> bool:
        if self.checkpoint_interval_s is None:
            return False
        return (time.time() - self._last_checkpoint) >= self.checkpoint_interval_s

    async def _checkpoint(self) -> None:
        """Sérialise l'état de tous les opérateurs stateful."""
        assert self._graph is not None
        logger.debug("Checkpoint déclenché.")
        for node in self._graph.stateful_nodes():
            # Dans un moteur complet, on appellerait node.serialize_state() ici.
            logger.debug("Checkpoint noeud : %s", node.name)
        self._last_checkpoint = time.time()

    def pause(self) -> None:
        """Met en pause l'exécution sans vider les buffers."""
        self._paused = True
        logger.info("Engine mis en pause.")

    def resume(self) -> None:
        """Reprend l'exécution après une pause."""
        self._paused = False
        logger.info("Engine repris.")

    def stop(self) -> None:
        """Arrête proprement l'exécution."""
        self._running = False
        logger.info("Arrêt de l'Engine demandé.")


"""
Connecteurs sources et sinks de Velta.

Ce module fournit les implémentations concrètes des sources et sinks prêtes
à l'emploi. Chaque connecteur est indépendant du moteur et peut être testé
sans démarrer un Engine complet.

Sources disponibles :
    SyntheticSource -- génère des messages synthétiques à débit configurable.
    FileSource      -- lit un fichier ligne par ligne.
    KafkaSource     -- consomme un topic Kafka (requiert velta[kafka]).
    HttpSource      -- reçoit des messages via HTTP POST (requiert velta[http]).

Sinks disponibles :
    ConsoleSink -- affiche les messages dans stdout.
    FileSink    -- écrit les messages au format JSONL.
    KafkaSink   -- publie les messages dans un topic Kafka (requiert velta[kafka]).
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from pathlib import Path
from typing import AsyncIterator, Optional

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Interfaces abstraites
# ---------------------------------------------------------------------------


class BaseSource:
    """Interface que toute source doit implémenter.

    Une source est responsable de produire des messages et d'émettre des
    watermarks. Elle gère son propre cycle de vie (connexion, déconnexion).
    """

    async def open(self) -> None:
        """Initialise la connexion ou les ressources de la source."""

    async def messages(self) -> AsyncIterator["Message"]:  # type: ignore[name-defined]
        """Générateur asynchrone de messages. Doit émettre des EOS en fin de flux."""
        raise NotImplementedError
        # pragma: no cover -- méthode abstraite
        yield  # rend la méthode syntaxiquement correcte comme générateur

    async def close(self) -> None:
        """Libère les ressources de la source."""


class BaseSink:
    """Interface que tout sink doit implémenter."""

    async def open(self) -> None:
        """Initialise la connexion ou les ressources du sink."""

    async def write(self, msg: "Message") -> None:  # type: ignore[name-defined]
        """Ecrit un message vers la destination externe."""
        raise NotImplementedError

    async def close(self) -> None:
        """Ferme proprement la connexion du sink."""


# ---------------------------------------------------------------------------
# Sources
# ---------------------------------------------------------------------------


class SyntheticSource(BaseSource):
    """Source synthétique à usage de test et de démonstration.

    Emet des messages dont la valeur est un entier incrémental, à la cadence
    spécifiée. Utile pour les labs sans infrastructure externe.

    Args:
        rate: Nombre de messages émis par seconde.
        count: Nombre total de messages à émettre. None = émission infinie.
        start_value: Valeur de départ des messages.
    """

    def __init__(
        self,
        rate: float = 10.0,
        count: Optional[int] = None,
        start_value: int = 0,
    ) -> None:
        self.rate = rate
        self.count = count
        self.start_value = start_value
        self._interval = 1.0 / rate

    async def messages(self) -> AsyncIterator:
        from .engine import Message  # import local pour éviter les imports circulaires

        emitted = 0
        value = self.start_value
        while self.count is None or emitted < self.count:
            yield Message(value=value, timestamp=time.time())
            value += 1
            emitted += 1
            await asyncio.sleep(self._interval)
        logger.debug("SyntheticSource : %d messages émis.", emitted)


class FileSource(BaseSource):
    """Source lisant un fichier ligne par ligne.

    Chaque ligne devient un message. Le fichier est lu entièrement avant
    d'émettre le premier message (comportement eager). Pour les gros fichiers,
    préférer un connecteur streaming.

    Args:
        path: Chemin vers le fichier source.
        encoding: Encodage du fichier. Défaut : utf-8.
    """

    def __init__(self, path: str | Path, encoding: str = "utf-8") -> None:
        self.path = Path(path)
        self.encoding = encoding

    async def open(self) -> None:
        if not self.path.exists():
            raise FileNotFoundError(f"Fichier source introuvable : {self.path}")
        logger.info("FileSource ouvert : %s", self.path)

    async def messages(self) -> AsyncIterator:
        from .engine import Message

        with self.path.open(encoding=self.encoding) as f:
            for i, line in enumerate(f):
                line = line.rstrip("\n")
                if line:
                    yield Message(value=line, timestamp=time.time(), key=str(i))
                    await asyncio.sleep(0)  # cède le contrôle à la boucle événementielle


class KafkaSource(BaseSource):
    """Source consommant un topic Kafka.

    Requiert le groupe d'extras [kafka] : `pip install "velta[kafka]"`.
    Utilise aiokafka en interne.

    Args:
        brokers: Liste des adresses broker (ex : ["localhost:9092"]).
        topic: Nom du topic à consommer.
        group_id: Identifiant du groupe de consommateurs.
        auto_offset_reset: Comportement au démarrage sans offset connu ("earliest" ou "latest").
    """

    def __init__(
        self,
        brokers: list[str],
        topic: str,
        group_id: str,
        auto_offset_reset: str = "earliest",
    ) -> None:
        self.brokers = brokers
        self.topic = topic
        self.group_id = group_id
        self.auto_offset_reset = auto_offset_reset
        self._consumer = None

    async def open(self) -> None:
        try:
            from aiokafka import AIOKafkaConsumer  # type: ignore[import]
        except ImportError as exc:
            raise ImportError(
                "Le connecteur Kafka requiert aiokafka. "
                "Installez-le avec : pip install 'velta[kafka]'"
            ) from exc

        self._consumer = AIOKafkaConsumer(
            self.topic,
            bootstrap_servers=self.brokers,
            group_id=self.group_id,
            auto_offset_reset=self.auto_offset_reset,
        )
        await self._consumer.start()
        logger.info("KafkaSource connecté : topic=%s, brokers=%s", self.topic, self.brokers)

    async def messages(self) -> AsyncIterator:
        from .engine import Message

        if self._consumer is None:
            raise RuntimeError("KafkaSource non ouvert. Appeler open() avant messages().")
        async for record in self._consumer:
            yield Message(
                value=json.loads(record.value),
                timestamp=record.timestamp / 1000.0,
                key=record.key.decode() if record.key else None,
                headers={k: v.decode() for k, v in record.headers},
            )

    async def close(self) -> None:
        if self._consumer:
            await self._consumer.stop()
            logger.info("KafkaSource fermé.")


# ---------------------------------------------------------------------------
# Sinks
# ---------------------------------------------------------------------------


class ConsoleSink(BaseSink):
    """Sink affichant les messages dans stdout. Utile pour le débogage et les démonstrations.

    Args:
        prefix: Préfixe affiché avant chaque valeur.
    """

    def __init__(self, prefix: str = "") -> None:
        self.prefix = prefix

    async def write(self, msg) -> None:
        print(f"{self.prefix}{msg.value}")


class FileSink(BaseSink):
    """Sink écrivant les messages au format JSONL (une ligne JSON par message).

    Args:
        path: Chemin du fichier de sortie.
        mode: Mode d'ouverture ("w" pour écraser, "a" pour ajouter). Défaut : "w".
    """

    def __init__(self, path: str | Path, mode: str = "w") -> None:
        self.path = Path(path)
        self.mode = mode
        self._file = None

    async def open(self) -> None:
        self._file = self.path.open(self.mode, encoding="utf-8")
        logger.info("FileSink ouvert : %s (mode=%s)", self.path, self.mode)

    async def write(self, msg) -> None:
        if self._file is None:
            raise RuntimeError("FileSink non ouvert. Appeler open() avant write().")
        record = {
            "value": msg.value,
            "timestamp": msg.timestamp,
            "key": msg.key,
        }
        self._file.write(json.dumps(record, ensure_ascii=False) + "\n")

    async def close(self) -> None:
        if self._file:
            self._file.close()
            logger.info("FileSink fermé : %s", self.path)


class KafkaSink(BaseSink):
    """Sink publiant les messages dans un topic Kafka.

    Requiert le groupe d'extras [kafka] : `pip install "velta[kafka]"`.

    Args:
        brokers: Liste des adresses broker.
        topic: Nom du topic cible.
    """

    def __init__(self, brokers: list[str], topic: str) -> None:
        self.brokers = brokers
        self.topic = topic
        self._producer = None

    async def open(self) -> None:
        try:
            from aiokafka import AIOKafkaProducer  # type: ignore[import]
        except ImportError as exc:
            raise ImportError(
                "Le connecteur Kafka requiert aiokafka. "
                "Installez-le avec : pip install 'velta[kafka]'"
            ) from exc

        self._producer = AIOKafkaProducer(bootstrap_servers=self.brokers)
        await self._producer.start()
        logger.info("KafkaSink connecté : topic=%s", self.topic)

    async def write(self, msg) -> None:
        if self._producer is None:
            raise RuntimeError("KafkaSink non ouvert.")
        value = json.dumps(msg.value, ensure_ascii=False).encode()
        key = msg.key.encode() if msg.key else None
        await self._producer.send(self.topic, value=value, key=key)

    async def close(self) -> None:
        if self._producer:
            await self._producer.stop()
            logger.info("KafkaSink fermé.")


"""
Utilitaires transverses de Velta.

Ce module regroupe les composants partagés par le moteur et les connecteurs :
spécifications de fenêtres temporelles, métriques internes, sérialisation
et logging structuré.

Classes principales :
    TumblingWindow   -- fenêtre non chevauchante de durée fixe.
    SlidingWindow    -- fenêtre glissante avec overlap.
    SessionWindow    -- fenêtre fermée sur inactivité.
    WindowSpec       -- type union des spécifications de fenêtres.
    Metric           -- compteur ou jauge interne pour les métriques du moteur.
    Serializer       -- sérialisation/désérialisation des messages.
    StructuredLogger -- wrapper de logging produisant des lignes JSON.
"""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass, field
from typing import List, Union


# ---------------------------------------------------------------------------
# Fenêtres temporelles
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class TumblingWindow:
    """Fenêtre non chevauchante de durée fixe.

    Les messages sont groupés en tranches consécutives de `duration_s` secondes.
    Chaque message appartient à exactement une fenêtre.

    Attributes:
        duration_s: Durée de la fenêtre en secondes.

    Example:
        Avec duration_s=60, les messages de 0 à 59s forment la fenêtre 1,
        ceux de 60 à 119s la fenêtre 2, etc.
    """

    duration_s: float

    def assign(self, timestamp: float) -> int:
        """Retourne l'identifiant de la fenêtre à laquelle appartient ce timestamp."""
        return int(timestamp // self.duration_s)

    def start_of(self, window_id: int) -> float:
        """Retourne l'horodatage de début de la fenêtre identifiée par window_id."""
        return window_id * self.duration_s

    def end_of(self, window_id: int) -> float:
        """Retourne l'horodatage de fin de la fenêtre identifiée par window_id."""
        return (window_id + 1) * self.duration_s


@dataclass(frozen=True)
class SlidingWindow:
    """Fenêtre glissante avec recouvrement.

    Chaque message peut appartenir à plusieurs fenêtres si `slide_s < duration_s`.

    Attributes:
        duration_s: Durée de chaque fenêtre en secondes.
        slide_s: Intervalle de déclenchement entre deux fenêtres consécutives.

    Example:
        duration_s=60, slide_s=10 : toutes les 10s, une nouvelle fenêtre de 60s s'ouvre.
        Un message peut appartenir à jusqu'à 6 fenêtres simultanées.
    """

    duration_s: float
    slide_s: float

    def __post_init__(self) -> None:
        if self.slide_s > self.duration_s:
            raise ValueError(
                f"slide_s ({self.slide_s}) ne peut pas dépasser duration_s ({self.duration_s})."
            )

    def assign(self, timestamp: float) -> List[int]:
        """Retourne la liste des identifiants de fenêtres auxquelles appartient ce timestamp."""
        latest_start_id = int(timestamp // self.slide_s)
        window_ids = []
        for i in range(latest_start_id, latest_start_id - int(self.duration_s / self.slide_s) - 1, -1):
            if i >= 0:
                start = i * self.slide_s
                if start <= timestamp < start + self.duration_s:
                    window_ids.append(i)
        return window_ids


@dataclass
class SessionWindow:
    """Fenêtre par session, fermée après une période d'inactivité.

    Une session reste ouverte tant que des messages arrivent à intervalle
    inférieur à `gap_s`. Dès qu'un silence de `gap_s` secondes est détecté,
    la session courante est fermée et la suivante débutera au prochain message.

    Attributes:
        gap_s: Durée maximale d'inactivité avant fermeture de la session.
    """

    gap_s: float
    _last_seen: float = field(default=0.0, init=False, repr=False)
    _session_id: int = field(default=0, init=False, repr=False)

    def assign(self, timestamp: float) -> int:
        """Assigne un message à une session. Crée une nouvelle session si nécessaire."""
        if timestamp - self._last_seen > self.gap_s:
            self._session_id += 1
        self._last_seen = timestamp
        return self._session_id


WindowSpec = Union[TumblingWindow, SlidingWindow, SessionWindow]


# ---------------------------------------------------------------------------
# Métriques
# ---------------------------------------------------------------------------


@dataclass
class Metric:
    """Compteur ou jauge interne utilisé par le moteur pour l'observabilité.

    Les métriques sont collectées en mémoire et peuvent être exportées
    vers un système externe (Prometheus, StatsD) via un exporter optionnel.

    Attributes:
        name: Nom de la métrique (format snake_case recommandé).
        labels: Étiquettes de dimensionnement (ex : {"operator": "filter"}).
    """

    name: str
    labels: dict = field(default_factory=dict)
    _value: float = field(default=0.0, init=False, repr=False)

    def increment(self, by: float = 1.0) -> None:
        """Incrémente le compteur."""
        self._value += by

    def set(self, value: float) -> None:
        """Fixe la valeur (utile pour les jauges)."""
        self._value = value

    @property
    def value(self) -> float:
        return self._value

    def to_dict(self) -> dict:
        return {"name": self.name, "value": self._value, "labels": self.labels}


class MetricRegistry:
    """Registre centralisé des métriques d'une instance de moteur.

    Permet d'enregistrer des métriques nommées et de les exporter groupées.
    """

    def __init__(self) -> None:
        self._metrics: dict[str, Metric] = {}

    def counter(self, name: str, **labels) -> Metric:
        """Retourne (ou crée) un compteur identifié par son nom et ses labels."""
        key = f"{name}:{json.dumps(labels, sort_keys=True)}"
        if key not in self._metrics:
            self._metrics[key] = Metric(name=name, labels=labels)
        return self._metrics[key]

    def snapshot(self) -> list[dict]:
        """Retourne l'état actuel de toutes les métriques."""
        return [m.to_dict() for m in self._metrics.values()]


# ---------------------------------------------------------------------------
# Sérialisation
# ---------------------------------------------------------------------------


class Serializer:
    """Sérialisation et désérialisation des messages Velta au format JSON.

    Utilisé pour la persistance des checkpoints et la transmission inter-processus.
    Les types non sérialisables nativement (datetime, bytes) sont convertis en str.
    """

    @staticmethod
    def serialize(msg) -> str:
        """Sérialise un Message en chaîne JSON."""
        return json.dumps(
            {
                "value": msg.value,
                "timestamp": msg.timestamp,
                "key": msg.key,
                "headers": msg.headers,
            },
            ensure_ascii=False,
            default=str,
        )

    @staticmethod
    def deserialize(data: str, message_class):
        """Désérialise une chaîne JSON en instance de message_class."""
        d = json.loads(data)
        return message_class(
            value=d["value"],
            timestamp=d["timestamp"],
            key=d.get("key"),
            headers=d.get("headers", {}),
        )


# ---------------------------------------------------------------------------
# Logging structuré
# ---------------------------------------------------------------------------


class StructuredLogger:
    """Wrapper de logging produisant des lignes JSON sur stdout.

    Chaque appel à `log()` produit une ligne JSON avec les champs standards
    (timestamp, level, message) enrichis de champs contextuels arbitraires.
    Compatible avec les agrégateurs de logs (Datadog, Loki, Cloud Logging).

    Args:
        component: Nom du composant source (ex : "engine", "scheduler").
    """

    LEVELS = {
        "debug": logging.DEBUG,
        "info": logging.INFO,
        "warning": logging.WARNING,
        "error": logging.ERROR,
    }

    def __init__(self, component: str) -> None:
        self.component = component
        self._logger = logging.getLogger(f"velta.{component}")

    def log(self, level: str, message: str, **context) -> None:
        """Emet une ligne de log structurée.

        Args:
            level: Niveau de log ("debug", "info", "warning", "error").
            message: Message principal.
            **context: Champs arbitraires ajoutés au payload JSON.
        """
        record = {
            "ts": time.time(),
            "level": level,
            "component": self.component,
            "msg": message,
            **context,
        }
        lvl = self.LEVELS.get(level, logging.INFO)
        self._logger.log(lvl, json.dumps(record, ensure_ascii=False, default=str))

    def info(self, message: str, **ctx) -> None:
        self.log("info", message, **ctx)

    def debug(self, message: str, **ctx) -> None:
        self.log("debug", message, **ctx)

    def warning(self, message: str, **ctx) -> None:
        self.log("warning", message, **ctx)

    def error(self, message: str, **ctx) -> None:
        self.log("error", message, **ctx)
