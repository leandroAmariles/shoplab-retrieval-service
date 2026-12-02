package com.shoplab.retrieval.infrastructure.in.rest.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.List;

/**
 * A chunk found by the search as the REST API publishes it, without the identifiers that only matter inside
 * {@code retrieval}. The last two fields exist only in the hybrid mode and are omitted otherwise, so a vector search
 * answers exactly as before LAB-35.
 *
 * @param source     file name of the document
 * @param title      readable title of the document
 * @param section    path of headings that contains the chunk, empty when there is none
 * @param position   position of the chunk in the document
 * @param score      cosine similarity with the query; the higher, the closer ({@code 0.0} when a hybrid search lost its
 *                   embedding, see {@code degraded})
 * @param text       text of the chunk
 * @param fusedScore Reciprocal Rank Fusion score (hybrid only): it orders the results, it is not a similarity
 * @param branches   branches that found the chunk, {@code VECTOR} and/or {@code LEXICAL} (hybrid only)
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record KnowledgeSearchHitResponse(String source, String title, String section, int position, double score,
        String text, Double fusedScore, List<String> branches) {

    public KnowledgeSearchHitResponse(String source, String title, String section, int position, double score,
            String text) {
        this(source, title, section, position, score, text, null, null);
    }
}
