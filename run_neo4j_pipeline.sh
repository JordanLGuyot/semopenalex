#!/bin/bash
# Runs the SemOpenAlex → Neo4j AuraDB pipeline against the local JSONL sample.
# Set the three environment variables below before running.
set -e

: "${NEO4J_URI:?Need to set NEO4J_URI (e.g. neo4j+s://<id>.databases.neo4j.io)}"
: "${NEO4J_USER:?Need to set NEO4J_USER}"
: "${NEO4J_PASSWORD:?Need to set NEO4J_PASSWORD}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "Starting Neo4j pipeline..."
python3 "$SCRIPT_DIR/transformation-scripts/semopenalex-works-neo4j.py"
echo "Pipeline complete."
