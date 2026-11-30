#!/usr/bin/env bash
# Fetch the framework files that hold Cypher, at pinned tags, as data: nothing here is installed,
# imported or run. Needs an authenticated gh. Run: ./fetch.sh <empty directory outside the repo>
# It writes <dir>/pins.tsv (repo, tag, commit) and one folder per repository.
set -u
out=${1:?usage: fetch.sh <directory>}
mkdir -p "$out"
: > "$out/pins.tsv"
fetch() { # repo tag file...
  local repo=$1 tag=$2; shift 2
  local sha
  sha=$(gh api "repos/$repo/commits/$tag" --jq .sha) || { echo "NO TAG $repo $tag"; return; }
  printf '%s\t%s\t%s\n' "$repo" "$tag" "$sha" >> "$out/pins.tsv"
  local d="$out/${repo/\//__}"
  for f in "$@"; do
    mkdir -p "$d/$(dirname "$f")"
    if gh api -H 'Accept: application/vnd.github.raw' "repos/$repo/contents/$f?ref=$sha" > "$d/$f" 2>/dev/null; then
      printf '%s\t%s\t%s\n' "$repo" "$f" "$(wc -l < "$d/$f")"
    else
      echo "MISSING $repo $f"; rm -f "$d/$f"
    fi
  done
}
G=graphiti_core/driver/neo4j/operations
fetch getzep/graphiti v0.32.1 LICENSE \
  $G/community_edge_ops.py $G/community_node_ops.py $G/entity_edge_ops.py $G/entity_node_ops.py \
  $G/episode_node_ops.py $G/episodic_edge_ops.py $G/graph_ops.py $G/has_episode_edge_ops.py \
  $G/next_episode_edge_ops.py $G/saga_node_ops.py $G/search_ops.py graphiti_core/driver/neo4j_driver.py \
  graphiti_core/models/nodes/node_db_queries.py graphiti_core/models/edges/edge_db_queries.py \
  graphiti_core/graph_queries.py graphiti_core/search/search_utils.py
fetch topoteretes/cognee v1.6.11 LICENSE cognee/infrastructure/databases/graph/neo4j_driver/adapter.py
L=libs/neo4j/langchain_neo4j
fetch langchain-ai/langchain-neo4j libs/neo4j/v0.11.0 LICENSE $L/chains/graph_qa/prompts.py $L/chains/graph_qa/cypher.py \
  $L/graphs/neo4j_graph.py $L/chat_message_histories/neo4j.py $L/vectorstores/neo4j_vector.py $L/checkpoint/_internal.py
fetch langchain-ai/langchain langchain==0.3.0 LICENSE docs/docs/how_to/graph_prompting.ipynb docs/docs/tutorials/graph.ipynb \
  docs/docs/how_to/graph_semantic.ipynb
N=llama-index-integrations/graph_stores/llama-index-graph-stores-neo4j/llama_index/graph_stores/neo4j
fetch run-llama/llama_index v0.14.26 LICENSE $N/neo4j_property_graph.py $N/base.py
fetch mem0ai/mem0 v1.0.11 LICENSE mem0/memory/graph_memory.py mem0/graphs/utils.py
fetch microsoft/graphrag v2.7.0 LICENSE examples_notebooks/community_contrib/neo4j/graphrag_import_neo4j_cypher.ipynb
fetch neo4j-contrib/mcp-neo4j mcp-neo4j-memory-v0.4.5 LICENSE.txt servers/mcp-neo4j-memory/src/mcp_neo4j_memory/neo4j_memory.py
fetch neo4j/neo4j-graphrag-python 1.24.0 LICENSE.txt NOTICE.txt src/neo4j_graphrag/neo4j_queries.py \
  src/neo4j_graphrag/generation/prompts.py examples/retrieve/text2cypher_search.py
fetch neo4j-labs/agent-memory python-v0.7.0 LICENSE src/neo4j_agent_memory/graph/queries.py src/neo4j_agent_memory/core/query.py
cat "$out/pins.tsv"
