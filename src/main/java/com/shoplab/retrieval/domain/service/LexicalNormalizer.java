package com.shoplab.retrieval.domain.service;

import java.util.Locale;

/**
 * Folds accents and case the same way the {@code retrieval.lexical_normalize} SQL function does, so terms configured
 * in Java compare equal to the lexemes PostgreSQL derives from the text (specs/LAB-35, research D-2). The character
 * table must stay identical to the one of {@code V8__chunk_full_text_search.sql}.
 */
public final class LexicalNormalizer {

    static final String ACCENTED = "ÁÀÂÃÄÅáàâãäåÉÈÊËéèêëÍÌÎÏíìîïÓÒÔÕÖóòôõöÚÙÛÜúùûüÇçÑñ";
    static final String PLAIN = "AAAAAAaaaaaaEEEEeeeeIIIIiiiiOOOOOoooooUUUUuuuuCcNn";

    private LexicalNormalizer() {
    }

    /** Lower-case text without the accents of Spanish and Portuguese; {@code null} stays {@code null}. */
    public static String normalize(String text) {
        if (text == null) {
            return null;
        }
        StringBuilder folded = new StringBuilder(text.length());
        for (int i = 0; i < text.length(); i++) {
            char current = text.charAt(i);
            int index = ACCENTED.indexOf(current);
            folded.append(index < 0 ? current : PLAIN.charAt(index));
        }
        return folded.toString().toLowerCase(Locale.ROOT);
    }
}
