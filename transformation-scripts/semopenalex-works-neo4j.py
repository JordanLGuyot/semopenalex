"""
Adapts the SemOpenAlex works transformation to load from a local JSONL file
into Neo4j AuraDB instead of pulling from S3 and writing RDF/TriG for GraphDB.

Usage:
    export NEO4J_URI="neo4j+s://<id>.databases.neo4j.io"
    export NEO4J_USER="neo4j"
    export NEO4J_PASSWORD="<password>"
    python3 semopenalex-works-neo4j.py
"""

import json
import os
import re
import time
from neo4j import GraphDatabase

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

INPUT_FILE = os.path.join(
    os.path.dirname(__file__),
    '../data-sample/cf_works_2023.jsonl'
)

NEO4J_URI      = os.environ["NEO4J_URI"]
NEO4J_USER     = os.environ.get("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = os.environ["NEO4J_PASSWORD"]

BATCH_SIZE = 500   # rows per Cypher transaction; safe for AuraDB

# ---------------------------------------------------------------------------
# String cleaning (kept identical to the original semopenalex-works.py)
# ---------------------------------------------------------------------------

replacements = [
    {"search": re.compile(r'"'),  "replace": ''},
    {"search": re.compile(r'\\'), "replace": ''},
    {"search": re.compile(r'\n'), "replace": ''},
    {"search": re.compile(r'\b'), "replace": ''},
    {"search": re.compile(r'\t'), "replace": ''},
    {"search": re.compile(r'\r'), "replace": ''},
    {"search": re.compile(r'\f'), "replace": ''},
]

replacements_url = [
    {"search": re.compile(r'"'),  "replace": '%22'},
    {"search": re.compile(r'\\'), "replace": '%5c'},
    {"search": re.compile(r'\n'), "replace": ''},
    {"search": re.compile(r'\r'), "replace": ''},
    {"search": re.compile(r'\t'), "replace": ''},
]


def clean(s):
    for r in replacements:
        if re.search(r["search"], s):
            s = re.sub(r["search"], r["replace"], s)
    return s


def clean_url(s):
    for r in replacements_url:
        if re.search(r["search"], s):
            s = re.sub(r["search"], r["replace"], s)
    return s


def inverted_to_plain_text(inverted_index):
    pos = {}
    for word, positions in inverted_index.items():
        for p in positions:
            pos[p] = word
    return ' '.join(pos[k] for k in sorted(pos))


def clean_date(s):
    return s.split("T")[0]


def validate_keyword_uri(uri):
    if uri.startswith('https://semopenalex.org/keyword/'):
        suffix = uri[len('https://semopenalex.org/keyword/'):].replace(',', '-')
        if re.match(r'^[a-zA-Z0-9\-]+$', suffix):
            return 'https://semopenalex.org/keyword/' + suffix
    return None


# ---------------------------------------------------------------------------
# Cypher queries
# ---------------------------------------------------------------------------

CREATE_INDEXES = [
    "CREATE INDEX work_id IF NOT EXISTS FOR (w:Work) ON (w.id)",
    "CREATE INDEX author_id IF NOT EXISTS FOR (a:Author) ON (a.id)",
    "CREATE INDEX institution_id IF NOT EXISTS FOR (i:Institution) ON (i.id)",
    "CREATE INDEX source_id IF NOT EXISTS FOR (s:Source) ON (s.id)",
    "CREATE INDEX topic_id IF NOT EXISTS FOR (t:Topic) ON (t.id)",
    "CREATE INDEX concept_id IF NOT EXISTS FOR (c:Concept) ON (c.id)",
]

MERGE_WORKS = """
UNWIND $batch AS row
MERGE (w:Work {id: row.id})
SET w += row.props
"""

MERGE_AUTHORS = """
UNWIND $batch AS row
MERGE (a:Author {id: row.author_id})
  ON CREATE SET a.display_name = row.display_name, a.orcid = row.orcid
MERGE (w:Work {id: row.work_id})
MERGE (a)-[r:AUTHORED]->(w)
SET r.position = row.position, r.is_corresponding = row.is_corresponding
"""

MERGE_INSTITUTIONS = """
UNWIND $batch AS row
MERGE (a:Author {id: row.author_id})
MERGE (i:Institution {id: row.institution_id})
MERGE (a)-[:AFFILIATED_WITH]->(i)
"""

MERGE_SOURCES = """
UNWIND $batch AS row
MERGE (s:Source {id: row.source_id})
  ON CREATE SET s.display_name = row.display_name,
                s.issn_l       = row.issn_l,
                s.is_oa        = row.is_oa
MERGE (w:Work {id: row.work_id})
MERGE (w)-[:PUBLISHED_IN]->(s)
"""

MERGE_TOPICS = """
UNWIND $batch AS row
MERGE (t:Topic {id: row.topic_id})
  ON CREATE SET t.display_name = row.display_name
MERGE (w:Work {id: row.work_id})
MERGE (w)-[r:HAS_TOPIC]->(t)
SET r.score = row.score
"""

MERGE_CONCEPTS = """
UNWIND $batch AS row
MERGE (c:Concept {id: row.concept_id})
MERGE (w:Work {id: row.work_id})
MERGE (w)-[r:HAS_CONCEPT]->(c)
SET r.score = row.score
"""

# CITES uses MATCH (not MERGE) on both ends so we never create stub Work nodes
MERGE_CITES = """
UNWIND $batch AS row
MATCH (w1:Work {id: row.from_id})
MATCH (w2:Work {id: row.to_id})
MERGE (w1)-[:CITES]->(w2)
"""


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def flush(session, query, batch):
    if batch:
        session.run(query, batch=batch)
    return []


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))

    print("Creating indexes...")
    with driver.session() as session:
        for q in CREATE_INDEXES:
            session.run(q)
    print("Indexes ready.")

    all_work_ids = set()

    work_batch        = []
    author_batch      = []
    institution_batch = []
    source_batch      = []
    topic_batch       = []
    concept_batch     = []
    cites_raw         = []   # collected for post-pass filtering

    error_count = 0
    start = time.ctime()
    print(f"Starting transformation at {start}")

    with driver.session() as session:
        with open(INPUT_FILE, 'r', encoding='utf-8') as f:
            for i, line in enumerate(f, start=1):
                # --- Parse JSON ---
                try:
                    work = json.loads(line)
                except Exception as e:
                    print(f"JSON parse error on line {i}: {e}")
                    error_count += 1
                    continue

                try:
                    work_id = work['id']   # full OpenAlex URI, e.g. "https://openalex.org/W..."
                    all_work_ids.add(work_id)

                    # --- Work node properties ---
                    props = {}

                    if work.get('doi'):
                        props['doi'] = work['doi']
                    if work.get('title'):
                        props['title'] = clean(work['title'])
                    if work.get('display_name'):
                        props['display_name'] = clean(work['display_name'])
                    if work.get('publication_year') is not None:
                        props['publication_year'] = work['publication_year']
                    if work.get('publication_date'):
                        props['publication_date'] = work['publication_date']
                    if work.get('type'):
                        props['type'] = work['type']
                    if work.get('type_crossref'):
                        props['type_crossref'] = work['type_crossref']
                    if work.get('cited_by_count') is not None:
                        props['cited_by_count'] = work['cited_by_count']
                    if work.get('is_retracted') is not None:
                        props['is_retracted'] = work['is_retracted']
                    if work.get('is_paratext') is not None:
                        props['is_paratext'] = work['is_paratext']
                    if work.get('language'):
                        props['language'] = work['language']
                    if work.get('locations_count') is not None:
                        props['locations_count'] = work['locations_count']
                    if work.get('countries_distinct_count') is not None:
                        props['countries_distinct_count'] = work['countries_distinct_count']
                    if work.get('institutions_distinct_count') is not None:
                        props['institutions_distinct_count'] = work['institutions_distinct_count']

                    # IDs sub-object
                    ids = work.get('ids') or {}
                    if ids.get('pmid'):
                        props['pmid'] = ids['pmid']
                    if ids.get('pmcid'):
                        props['pmcid'] = ids['pmcid']
                    if ids.get('mag') is not None:
                        props['mag_id'] = ids['mag']

                    # Biblio (flattened)
                    biblio = work.get('biblio') or {}
                    if biblio.get('volume'):
                        props['volume'] = clean(str(biblio['volume']))
                    if biblio.get('issue'):
                        props['issue'] = clean(str(biblio['issue']))
                    if biblio.get('first_page'):
                        props['first_page'] = clean(str(biblio['first_page']))
                    if biblio.get('last_page'):
                        props['last_page'] = clean(str(biblio['last_page']))

                    # Open access (flattened)
                    oa = work.get('open_access') or {}
                    if oa.get('is_oa') is not None:
                        props['is_oa'] = oa['is_oa']
                    if oa.get('oa_status'):
                        props['oa_status'] = oa['oa_status']
                    if oa.get('oa_url'):
                        props['oa_url'] = clean_url(oa['oa_url'])
                    if oa.get('any_repository_has_fulltext') is not None:
                        props['any_repository_has_fulltext'] = oa['any_repository_has_fulltext']

                    # APC list (flattened)
                    apc_list = work.get('apc_list') or {}
                    if apc_list.get('value') is not None:
                        props['apc_list_value'] = apc_list['value']
                    if apc_list.get('currency'):
                        props['apc_list_currency'] = apc_list['currency']
                    if apc_list.get('value_usd') is not None:
                        props['apc_list_value_usd'] = apc_list['value_usd']

                    # APC paid (flattened)
                    apc_paid = work.get('apc_paid') or {}
                    if apc_paid.get('value') is not None:
                        props['apc_paid_value'] = apc_paid['value']
                    if apc_paid.get('currency'):
                        props['apc_paid_currency'] = apc_paid['currency']
                    if apc_paid.get('value_usd') is not None:
                        props['apc_paid_value_usd'] = apc_paid['value_usd']

                    # MeSH as list property
                    mesh_ids = [
                        "http://id.nlm.nih.gov/mesh/" + clean_url(m['descriptor_ui'])
                        for m in (work.get('mesh') or [])
                        if m.get('descriptor_ui')
                    ]
                    if mesh_ids:
                        props['mesh_ids'] = mesh_ids

                    # Indexed-in as list property
                    indexed_in = work.get('indexed_in') or []
                    if indexed_in:
                        props['indexed_in'] = list(indexed_in)

                    # Keywords as list property (score >= 0.5, valid URI)
                    keyword_ids = []
                    for kw in work.get('keywords') or []:
                        kw_uri = (kw.get('id') or '').replace(
                            'https://openalex.org/keywords/',
                            'https://semopenalex.org/keyword/'
                        )
                        kw_uri = validate_keyword_uri(kw_uri)
                        if kw_uri and (kw.get('score') or 0) >= 0.5:
                            keyword_ids.append(kw_uri)
                    if keyword_ids:
                        props['keyword_ids'] = keyword_ids

                    # SDGs as list property (score >= 0.4)
                    sdg_ids = [
                        g['id'].replace('https://', 'http://')
                        for g in (work.get('sustainable_development_goals') or [])
                        if g.get('id') and (g.get('score') or 0) >= 0.4
                    ]
                    if sdg_ids:
                        props['sdg_ids'] = sdg_ids

                    # Dates
                    if work.get('updated_date'):
                        props['updated_date'] = clean_date(work['updated_date'])
                    if work.get('created_date'):
                        props['created_date'] = work['created_date']

                    # Abstract (reconstructed from inverted index)
                    abstract_idx = work.get('abstract_inverted_index')
                    if abstract_idx:
                        abstract = clean(inverted_to_plain_text(abstract_idx))
                        if abstract:
                            props['abstract'] = abstract

                    work_batch.append({'id': work_id, 'props': props})

                    # --- Author relationships ---
                    for idx, authorship in enumerate(work.get('authorships') or []):
                        author = authorship.get('author') or {}
                        author_id = author.get('id')
                        if not author_id:
                            continue

                        author_batch.append({
                            'work_id':         work_id,
                            'author_id':       author_id,
                            'display_name':    author.get('display_name'),
                            'orcid':           author.get('orcid'),
                            'position':        idx,
                            'is_corresponding': authorship.get('is_corresponding', False),
                        })

                        # Institution stubs linked to author
                        for inst in authorship.get('institutions') or []:
                            inst_id = inst.get('id')
                            if inst_id:
                                institution_batch.append({
                                    'author_id':      author_id,
                                    'institution_id': inst_id,
                                })

                    # --- Source (from primary_location) ---
                    primary_loc = work.get('primary_location') or {}
                    source = primary_loc.get('source') or {}
                    if source.get('id'):
                        source_batch.append({
                            'work_id':      work_id,
                            'source_id':    source['id'],
                            'display_name': source.get('display_name'),
                            'issn_l':       source.get('issn_l'),
                            'is_oa':        source.get('is_oa'),
                        })

                    # --- Topic relationships ---
                    for topic in work.get('topics') or []:
                        topic_id = topic.get('id')
                        if topic_id:
                            topic_batch.append({
                                'work_id':      work_id,
                                'topic_id':     topic_id,
                                'display_name': topic.get('display_name'),
                                'score':        topic.get('score'),
                            })

                    # --- Concept relationships (score >= 0.3) ---
                    for concept in work.get('concepts') or []:
                        concept_id = concept.get('id')
                        score = concept.get('score') or 0
                        if concept_id and score >= 0.3:
                            concept_batch.append({
                                'work_id':    work_id,
                                'concept_id': concept_id,
                                'score':      score,
                            })

                    # --- Citations (raw; filtered in post-pass) ---
                    for ref in work.get('referenced_works') or []:
                        if ref:
                            cites_raw.append({'from_id': work_id, 'to_id': ref})

                except Exception as e:
                    print(f"Error on line {i}: {e}")
                    error_count += 1
                    continue

                # --- Flush full batches ---
                if len(work_batch) >= BATCH_SIZE:
                    work_batch = flush(session, MERGE_WORKS, work_batch)
                if len(author_batch) >= BATCH_SIZE:
                    author_batch = flush(session, MERGE_AUTHORS, author_batch)
                if len(institution_batch) >= BATCH_SIZE:
                    institution_batch = flush(session, MERGE_INSTITUTIONS, institution_batch)
                if len(source_batch) >= BATCH_SIZE:
                    source_batch = flush(session, MERGE_SOURCES, source_batch)
                if len(topic_batch) >= BATCH_SIZE:
                    topic_batch = flush(session, MERGE_TOPICS, topic_batch)
                if len(concept_batch) >= BATCH_SIZE:
                    concept_batch = flush(session, MERGE_CONCEPTS, concept_batch)

                if i % 500 == 0:
                    print(f"  Processed {i} works...")

        # --- Flush remaining batches ---
        flush(session, MERGE_WORKS,        work_batch)
        flush(session, MERGE_AUTHORS,      author_batch)
        flush(session, MERGE_INSTITUTIONS, institution_batch)
        flush(session, MERGE_SOURCES,      source_batch)
        flush(session, MERGE_TOPICS,       topic_batch)
        flush(session, MERGE_CONCEPTS,     concept_batch)

        # --- Post-pass: CITES (only between works present in the dataset) ---
        cites_batch = []
        internal = 0
        for pair in cites_raw:
            if pair['to_id'] in all_work_ids:
                cites_batch.append(pair)
                internal += 1
                if len(cites_batch) >= BATCH_SIZE:
                    cites_batch = flush(session, MERGE_CITES, cites_batch)
        flush(session, MERGE_CITES, cites_batch)

    driver.close()

    print(f"\nDone.")
    print(f"  Works processed : {i}")
    print(f"  Errors          : {error_count}")
    print(f"  Internal citations (CITES): {internal}")
    print(f"  Start: {start}")
    print(f"  End  : {time.ctime()}")


if __name__ == '__main__':
    main()
