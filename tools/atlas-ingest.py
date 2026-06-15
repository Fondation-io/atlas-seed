#!/usr/bin/env python3
"""Ingestion de corpus d'évaluation pour le fil rouge Atlas (parcours P4).

NE GÉNÈRE RIEN. Télécharge / lit des benchmarks publics LABELLISÉS par des humains et les
matérialise en arborescence de fichiers (filesystem-as-context, point de vue Karpathy), puis
émet le « gold » qui rend les métriques honnêtes (non circulaires) :

  - scifact : BEIR/SciFact (retrieval scientifique, qrels)      -> métrique J3 (recall@k, nDCG)
  - 2wiki   : 2WikiMultiHopQA (multi-sauts, preuves en triplets) -> J3 (recall) + J4 (graphe)

Le corpus matérialisé et le gold se branchent sur Atlas via corpus.manifest.json (le pipeline
ne lit que le manifeste, jamais de chemin en dur). Voir docs/p4-atlas/DATA.md (sources, licences,
non-redistribution).

Usage :
  python3 scripts/atlas-ingest.py scifact --out <dir> [--limit-queries 100]
  python3 scripts/atlas-ingest.py 2wiki --input dev.json --out <dir> [--limit 200]
  python3 scripts/atlas-ingest.py --demo --out <dir>   # pipeline hors-ligne (données jouets)

Dépendances : stdlib uniquement (urllib, zipfile, json). 2wiki lit un fichier local (téléchargé
depuis la source officielle ; voir DATA.md) pour rester robuste aux changements d'hébergement.
"""
import argparse
import json
import os
import re
import sys
import urllib.request
import zipfile

SCIFACT_URL = "https://public.ukp.informatik.tu-darmstadt.de/thakur/BEIR/datasets/scifact.zip"


def slug(s, maxlen=80):
    s = re.sub(r"[^\w\s-]", "", str(s)).strip().lower()
    s = re.sub(r"[\s_-]+", "-", s)
    return (s or "sans-titre")[:maxlen]


def write_text(path, content):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(content)


def write_jsonl(path, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")


def write_manifest(out, dataset, domaine, n_docs, gold_files, note):
    manifest = {
        "version": "1.0",
        "domaine": domaine,
        "corpus_actif": f"corpus/{dataset}",
        "source_benchmark": dataset,
        "structure": {"docs": f"corpus/{dataset}/docs/ ({n_docs} fichiers)",
                      "index": f"corpus/{dataset}/INDEX.md"},
        "gold": gold_files,
        "points_entree": [{"chemin": f"corpus/{dataset}/INDEX.md",
                           "role": "Carte d'exploration, à lire en premier."}],
        "contrat_substitution": {
            "description": ("Corpus issu d'un benchmark public labellisé. Pour un corpus client, "
                            "fournir un dossier corpus/<client>/ de même structure + un gold "
                            "équivalent, puis mettre à jour corpus_actif. Aucun chemin en dur."),
            "note": note,
        },
    }
    write_text(os.path.join(out, "corpus.manifest.json"),
               json.dumps(manifest, ensure_ascii=False, indent=2))


# ---------------------------------------------------------------- 2WikiMultiHopQA
def read_records(input_path):
    """Lit le fichier 2Wiki : JSON (liste) ou JSONL (une ligne par enregistrement)."""
    txt = open(input_path, encoding="utf-8").read().strip()
    if txt.startswith("["):
        return json.loads(txt)
    return [json.loads(l) for l in txt.splitlines() if l.strip()]


def materialize_2wiki(records, out, limit):
    if limit:
        records = records[:limit]
    docs = {}          # title -> texte
    qrels, triples, questions = [], [], []
    for i, r in enumerate(records):
        qid = str(r.get("id") or r.get("_id") or i)
        for item in r.get("context", []):
            title = item[0]
            sents = item[1]
            text = " ".join(sents) if isinstance(sents, list) else str(sents)
            docs.setdefault(title, text)
        sf_titles = sorted({sf[0] for sf in r.get("supporting_facts", []) if sf})
        ev = r.get("evidences") or r.get("evidence") or []
        q = r["question"]
        a = r.get("answer", "")
        questions.append({"qid": qid, "question": q, "answer": a, "type": r.get("type", "")})
        qrels.append({"qid": qid, "relevant_titles": sf_titles})  # gold retrieval (J3)
        triples.append({"qid": qid, "answer": a, "evidences": ev})  # gold graphe (J4)

    docdir = os.path.join(out, "corpus", "2wiki", "docs")
    index = ["# INDEX du corpus 2WikiMultiHopQA (matérialisé pour Atlas)", "",
             f"> {len(docs)} documents (un par entité Wikipedia). Explorer ici avant d'indexer.", ""]
    for title, text in sorted(docs.items()):
        fn = f"{slug(title)}.md"
        write_text(os.path.join(docdir, fn), f"# {title}\n\n{text}\n")
        index.append(f"- [{title}](docs/{fn})")
    write_text(os.path.join(out, "corpus", "2wiki", "INDEX.md"), "\n".join(index) + "\n")

    write_jsonl(os.path.join(out, "gold", "2wiki", "questions.jsonl"), questions)
    write_jsonl(os.path.join(out, "gold", "2wiki", "qrels.jsonl"), qrels)
    write_jsonl(os.path.join(out, "gold", "2wiki", "triples.jsonl"), triples)

    write_manifest(
        out, "2wiki",
        "2WikiMultiHopQA — questions multi-sauts sur Wikipedia/Wikidata (corpus d'évaluation public)",
        len(docs),
        {"questions": "gold/2wiki/questions.jsonl",
         "qrels_retrieval": "gold/2wiki/qrels.jsonl (titres pertinents par question — recall@k)",
         "triples_graphe": "gold/2wiki/triples.jsonl (triplets sujet-relation-objet — arêtes gold)"},
        "Preuves en triplets : comparer le graphe extrait par l'agent aux evidences gold.",
    )
    return {"docs": len(docs), "questions": len(questions),
            "avec_triplets": sum(1 for t in triples if t["evidences"])}


# ---------------------------------------------------------------- BEIR / SciFact
def ingest_scifact(out, limit_queries):
    tmp = os.path.join(out, "_dl")
    os.makedirs(tmp, exist_ok=True)
    zip_path = os.path.join(tmp, "scifact.zip")
    if not os.path.exists(zip_path):
        print(f"Téléchargement {SCIFACT_URL} …")
        urllib.request.urlretrieve(SCIFACT_URL, zip_path)
    with zipfile.ZipFile(zip_path) as z:
        z.extractall(tmp)
    base = os.path.join(tmp, "scifact")

    corpus = {}
    for line in open(os.path.join(base, "corpus.jsonl"), encoding="utf-8"):
        d = json.loads(line)
        corpus[d["_id"]] = {"title": d.get("title", ""), "text": d.get("text", "")}
    queries = {}
    for line in open(os.path.join(base, "queries.jsonl"), encoding="utf-8"):
        d = json.loads(line)
        queries[d["_id"]] = d.get("text", "")
    qrels = []  # (qid, docid, score)
    qrels_path = os.path.join(base, "qrels", "test.tsv")
    with open(qrels_path, encoding="utf-8") as f:
        for ln in f:
            parts = ln.strip().split("\t")
            if len(parts) != 3 or parts[0] == "query-id":
                continue
            qrels.append((parts[0], parts[1], int(parts[2])))
    return _materialize_scifact(out, corpus, queries, qrels, limit_queries)


def _materialize_scifact(out, corpus, queries, qrels, limit_queries):
    # jeu d'éval = sous-ensemble de requêtes (avec leur gold), corpus matérialisé en entier
    qids = []
    for r in qrels:
        if r[0] not in qids:
            qids.append(r[0])
    if limit_queries:
        qids = qids[:limit_queries]
    qset = set(qids)
    sel_qrels = [r for r in qrels if r[0] in qset]

    docdir = os.path.join(out, "corpus", "scifact", "docs")
    index = ["# INDEX du corpus BEIR/SciFact (matérialisé pour Atlas)", "",
             f"> {len(corpus)} documents (résumés d'articles scientifiques). Cible du retrieval.", ""]
    for did, d in sorted(corpus.items()):
        fn = f"{did}.md"
        title = d["title"] or f"Document {did}"
        write_text(os.path.join(docdir, fn), f"# {title}\n\n{d['text']}\n")
        index.append(f"- [{did} · {title}](docs/{fn})")
    write_text(os.path.join(out, "corpus", "scifact", "INDEX.md"), "\n".join(index) + "\n")

    write_jsonl(os.path.join(out, "gold", "scifact", "queries.jsonl"),
                [{"qid": q, "question": queries.get(q, "")} for q in qids])
    qrels_out = os.path.join(out, "gold", "scifact", "qrels-test.tsv")
    write_text(qrels_out, "query-id\tcorpus-id\tscore\n"
               + "".join(f"{q}\t{d}\t{s}\n" for q, d, s in sel_qrels))

    write_manifest(
        out, "scifact",
        "BEIR/SciFact — vérification de claims scientifiques (corpus d'évaluation public)",
        len(corpus),
        {"queries": "gold/scifact/queries.jsonl",
         "qrels": "gold/scifact/qrels-test.tsv (query-id, corpus-id, score — recall@k / nDCG)"},
        "qrels = jugements de pertinence humains ; mesurer le retrieval contre eux.",
    )
    return {"docs": len(corpus), "queries": len(qids), "qrels": len(sel_qrels)}


# ---------------------------------------------------------------- démo hors-ligne
def demo(out):
    recs = [
        {"id": "q1", "type": "compositional",
         "question": "Quelle est la nationalité du réalisateur du film Vertigo ?",
         "answer": "américaine",
         "context": [["Vertigo (film)", ["Vertigo est un film de 1958.", "Il est réalisé par Alfred Hitchcock."]],
                     ["Alfred Hitchcock", ["Alfred Hitchcock est un réalisateur britannique naturalisé américain."]]],
         "supporting_facts": [["Vertigo (film)", 1], ["Alfred Hitchcock", 0]],
         "evidences": [["Vertigo", "réalisateur", "Alfred Hitchcock"],
                       ["Alfred Hitchcock", "nationalité", "américaine"]]},
        {"id": "q2", "type": "comparison",
         "question": "Lequel est né en premier, A ou B ?", "answer": "A",
         "context": [["Personne A", ["A est née en 1900."]], ["Personne B", ["B est née en 1920."]]],
         "supporting_facts": [["Personne A", 0], ["Personne B", 0]],
         "evidences": [["Personne A", "date de naissance", "1900"],
                       ["Personne B", "date de naissance", "1920"]]},
    ]
    stats = materialize_2wiki(recs, out, limit=None)
    print(f"DÉMO 2wiki -> {stats}")
    print("Vérifie l'arborescence générée sous", out)


def main():
    ap = argparse.ArgumentParser(description="Ingestion de corpus d'éval pour le fil rouge Atlas.")
    ap.add_argument("dataset", nargs="?", choices=["scifact", "2wiki"], help="benchmark à ingérer")
    ap.add_argument("--input", help="fichier 2Wiki local (dev.json / train.jsonl)")
    ap.add_argument("--out", default="docs/p4-atlas/_data", help="dossier de sortie (gitignoré)")
    ap.add_argument("--limit", type=int, default=0, help="2wiki : nb de questions (0 = tout)")
    ap.add_argument("--limit-queries", type=int, default=100, help="scifact : nb de requêtes d'éval")
    ap.add_argument("--demo", action="store_true", help="pipeline hors-ligne sur données jouets")
    a = ap.parse_args()

    os.makedirs(a.out, exist_ok=True)
    if a.demo:
        demo(a.out)
    elif a.dataset == "2wiki":
        if not a.input:
            sys.exit("--input requis pour 2wiki (fichier officiel ; voir docs/p4-atlas/DATA.md)")
        stats = materialize_2wiki(read_records(a.input), a.out, a.limit or None)
        print(f"2wiki -> {stats}")
    elif a.dataset == "scifact":
        stats = ingest_scifact(a.out, a.limit_queries)
        print(f"scifact -> {stats}")
    else:
        ap.error("préciser un dataset (scifact|2wiki) ou --demo")


if __name__ == "__main__":
    main()
