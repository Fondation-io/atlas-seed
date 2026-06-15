# Atlas — projet fil rouge du parcours P4

Bienvenue sur **Atlas**, le projet que tu fais grandir tout au long du parcours avancé
« Agent codeur augmenté ». Tu pars d'un corpus en vrac et tu lui construis, jour après jour,
une couche de connaissance de plus en plus outillée — le tout packagé en Skills portables,
sans aucun framework d'orchestration.

## Démarrer

1. **Forke** ce dépôt sur ton compte (bouton *Fork*), puis clone ton fork :

   ```bash
   git clone https://github.com/<ton-login>/atlas-seed.git atlas
   cd atlas
   ```

2. Regarde l'état de départ. Le corpus est **volontairement brut** :

   ```bash
   ls corpus/raw/      # doc-dump-a.md, doc-dump-b.md, code.py : du fourre-tout
   cat corpus.manifest.json
   ```

   Gros fichiers, noms génériques, aucun INDEX, aucune mémoire de projet. C'est normal :
   le module 2 te fait restructurer tout ça.

3. À chaque module, tu travailles sur une **branche de jalon** que tu ouvres en PR à la fin :

   ```bash
   git checkout -b etat/P4J2-fin   # exemple pour le module 2
   ```

## La progression

| Module | Tu construis | Atlas y gagne |
|---|---|---|
| **M1 — Skills & portabilité** | une Skill de coding packagée, portée sur 2 codeurs | le patron de capitalisation rejoué ensuite |
| **M2 — Mémoire & exploration** | arborescence navigable, `INDEX.md`, `MEMOIRE.md`, Skill d'exploration | corpus brut rendu explorable sans vecteur (réponses traçables par navigation/grep) |
| **M3 — RAG documentaire** | chunking, embeddings, index `sqlite-vec`, Skill de retrieval | un retrieval **mesuré** (recall@k contre un gold) |
| **M4 — Graph RAG** | graphe entités-relations (SQLite), Skill de requête hybride | un graphe comparé aux **triplets gold**, questions multi-sauts résolues |
| **M5 — Process & sécurité** | Skill de process gouvernée, sandbox, anti-injection, portfolio | le pipeline Atlas gouverné, isolé, résistant à une injection |

## Deux corpus, deux usages

- **Exploration (M2)** : le corpus `corpus/raw/` ci-dessus. Le critère n'est pas une métrique,
  c'est la **traçabilité** (quels fichiers ton agent a consultés pour répondre).
- **Mesure (M3 et M4)** : on **ne fabrique pas** le corpus ni les réponses de référence — ce
  serait une évaluation circulaire. On récupère un **benchmark public labellisé par des humains**
  avec l'outil fourni :

  ```bash
  # Test hors-ligne de l'outillage (données jouets)
  python3 tools/atlas-ingest.py --demo --out _data/demo

  # Corpus de mesure du retrieval (module 3)
  python3 tools/atlas-ingest.py scifact --out _data/scifact --limit-queries 100

  # Corpus multi-sauts + triplets de graphe (modules 3 et 4) : voir l'aide pour la source
  python3 tools/atlas-ingest.py 2wiki --input <fichier_officiel> --out _data/2wiki --limit 300
  ```

  Chaque ingestion écrit `corpus/<dataset>/` (les documents en fichiers) + `gold/<dataset>/`
  (qrels, triplets, questions de référence) + un `corpus.manifest.json` propre au corpus. Tes
  Skills ne lisent **que** le manifeste, jamais un chemin en dur. Les données ne sont pas
  versionnées (`_data/` est ignoré) : chacun les télécharge sous les termes de leur licence.

## Le contrat du manifeste

`corpus.manifest.json` est le **seul** point d'entrée du corpus pour ton code. Il décrit le
domaine, les sources (type, chemin, description), la structure, les points d'entrée, et — pour
un corpus d'évaluation — le gold associé. Conséquence : substituer le corpus standard par celui
d'un client réel = fournir un dossier conforme au manifeste, sans toucher à tes Skills.

## Dossiers

```
corpus/raw/    -- corpus de départ (brut, à restructurer en M2)
tools/         -- outillage fourni (ingestion des corpus d'évaluation)
skills/        -- tes Skills produites au fil des modules
eval/          -- tes jeux d'évaluation et rapports de métrique (M3, M4)
portfolio/     -- les livrables que tu assembles pour l'évaluation finale (M5)
```

Bonne route. Atlas n'attend que toi.
