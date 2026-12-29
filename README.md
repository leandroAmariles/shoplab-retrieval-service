# shoplab-retrieval-service

La base de conocimiento de ShopLab Helpdesk: documentos, sus vectores y la búsqueda sobre ellos. Salió del módulo
`retrieval` del monolito (LAB-129, ADR-0031).

## API

| Operación | Qué hace |
|---|---|
| `POST /api/documents` | sube un PDF o Markdown (máximo 10 MiB), lo trocea `ingest` y se indexa |
| `GET /api/documents` | lista los documentos y su estado de indexado |
| `GET /api/knowledge/search?query=&limit=` | búsqueda por similitud, sin umbral |
| `GET /api/knowledge/search?query=&limit=&searchMode=HYBRID` | además de la similitud, busca por texto completo y fusiona con RRF (LAB-35) |
| `GET /api/knowledge/products/search?query=&searchMode=HYBRID` | lo mismo para el catálogo |

El contrato está en `shoplab-contracts` (`openapi/retrieval/v1`). Los stubs que usan los consumidores son
`com.shoplab:shoplab-retrieval-service:<versión>:stubs`. No hay autenticación hasta que exista el login (LAB-61).

## Dependencias

| Qué | Variable | Por defecto |
|---|---|---|
| PostgreSQL con pgvector, base propia | `POSTGRES_URL`, `POSTGRES_USER`, `POSTGRES_PASSWORD` | `localhost:5432/retrieval` |
| `ingest` | `SHOPLAB_RETRIEVAL_INGEST_BASE_URL` | `http://localhost:8000` |
| Gateway de modelos | `SPRING_AI_OPENAI_BASE_URL`, `SPRING_AI_OPENAI_API_KEY` | `http://localhost:4000/v1` |
| Modelo detrás de `embeddings` | `SHOPLAB_RETRIEVAL_EMBEDDING_MODEL_NAME` | `bge-m3` |

`SHOPLAB_RETRIEVAL_EMBEDDING_MODEL_NAME` debe ser el modelo de los vectores guardados; si no, la búsqueda responde
vacío. El esquema `retrieval` se migra al arrancar y la extensión `vector` debe poder crearse o existir ya.

## Búsqueda híbrida (LAB-35)

`searchMode` es opcional: sin él (o con `VECTOR`) la respuesta es la de siempre; `HYBRID` fusiona la búsqueda vectorial con
una de texto completo (`retrieval.chunk_lexical`, índice GIN, configuración `shoplab_fts`) mediante Reciprocal Rank
Fusion. Un modo desconocido responde `422 SLHD_RETR_00015`. La respuesta híbrida añade `mode`, `degraded`,
`degradationReason`, `vectorCandidates`, `lexicalCandidates` y, por resultado, `fusedScore` y `branches`. Si falla el
modelo de embeddings responde solo la rama léxica (`degraded=true`) y si falla la léxica, solo la vectorial.

| Propiedad | Variable | Por defecto |
|---|---|---|
| `shoplab.retrieval.hybrid.rrf-k` | `SHOPLAB_RETRIEVAL_HYBRID_RRF_K` | `60` |
| `shoplab.retrieval.hybrid.candidate-multiplier` | `SHOPLAB_RETRIEVAL_HYBRID_CANDIDATE_MULTIPLIER` | `4` |
| `shoplab.retrieval.hybrid.min-candidates` | `SHOPLAB_RETRIEVAL_HYBRID_MIN_CANDIDATES` | `20` |
| `shoplab.retrieval.hybrid.max-candidates` | `SHOPLAB_RETRIEVAL_HYBRID_MAX_CANDIDATES` | `200` |
| `shoplab.retrieval.hybrid.branch-timeout` | `SHOPLAB_RETRIEVAL_HYBRID_BRANCH_TIMEOUT` | `5s` |
| `shoplab.retrieval.hybrid.max-query-chars` | `SHOPLAB_RETRIEVAL_HYBRID_MAX_QUERY_CHARS` | `512` |
| `shoplab.retrieval.hybrid.catalog-ignored-terms` | `SHOPLAB_RETRIEVAL_HYBRID_CATALOG_IGNORED_TERMS` | `producto,catalogo,categoria,precio,referencia,brl,disponibilidad,stock,unidades,agotado` |

La migración `V8` crea `chunk_lexical` y la rellena desde los fragmentos existentes (sin recalcular embeddings); se aplica
sola al arrancar. Métricas: `retrieval.search.hybrid`, `retrieval.search.hybrid.branch.duration`,
`retrieval.search.hybrid.contribution` y `retrieval.search.hybrid.degraded`, con etiquetas acotadas y sin el texto de la
consulta. Decisión: [ADR-0038](https://github.com/leandroAmariles/shoplab-helpdesk/blob/main/docs/adr/0038-busqueda-hibrida-tsvector-rrf.md).

## Persistencia y embeddings (LAB-139)

| Propiedad | Variable | Por defecto |
|---|---|---|
| `shoplab.persistence.mode` | `SHOPLAB_PERSISTENCE_MODE` | `r2dbc` (`jdbc` vuelve a los adaptadores anteriores) |
| `shoplab.retrieval.search.hnsw-ef-search` | `SHOPLAB_RETRIEVAL_SEARCH_HNSW_EF_SEARCH` | `40` (entre `1` y `1000`; solo en modo `r2dbc`) |

En modo `r2dbc` la conexión sale de `R2DBC_URL` y no hay bean `DataSource`: JDBC solo lo usa Flyway al arrancar, así que
`POSTGRES_URL` sigue haciendo falta. Cada búsqueda es una transacción con `SET LOCAL` (`hnsw.ef_search`,
`hnsw.iterative_scan=relaxed_order` y `statement_timeout`), y cancelar la petición cancela la sentencia en PostgreSQL.

**Vuelta atrás:** arrancar con `SHOPLAB_PERSISTENCE_MODE=jdbc`. No hay migraciones ni cambios de datos que deshacer. El
cliente de embeddings (`WebClient`, propiedades `spring.ai.openai.*`) es el mismo en los dos modos.

## Construir y probar

```bash
./mvnw clean verify                 # necesita Docker (Testcontainers)
docker build -t retrieval-service .
```

## Publicar

`release-please` abre el PR de release; al fusionarlo se crea el tag, que publica la imagen y la despliega, y la
release, que publica los stubs.
