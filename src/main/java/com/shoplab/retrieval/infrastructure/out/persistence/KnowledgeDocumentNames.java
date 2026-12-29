package com.shoplab.retrieval.infrastructure.out.persistence;

import com.shoplab.retrieval.domain.model.enums.KnowledgeTopic;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * What the name of a knowledge document says about it: its topic and its type. The same reading for the R2DBC and
 * for the legacy JDBC adapters, so the metadata of a chunk does not depend on the persistence mode. A document that
 * does not follow the naming of the corpus (one uploaded from the admin screen) has neither.
 */
public final class KnowledgeDocumentNames {

    private static final Pattern KB_TOPIC_PATTERN = Pattern.compile(
            "^(shipping|returns|warranty|payments|privacy)-");
    private static final Pattern KB_FAQ_PATTERN = Pattern.compile("(^|[-_])faq([-_.]|$)", Pattern.CASE_INSENSITIVE);

    private KnowledgeDocumentNames() {
    }

    /** The topic of the document ({@code shipping-faq.md} is {@code shipping}); null when its name has none. */
    public static String topicOf(String documentName) {
        if (documentName == null) {
            return null;
        }
        Matcher matcher = KB_TOPIC_PATTERN.matcher(documentName.toLowerCase(Locale.ROOT));
        if (!matcher.find()) {
            return null;
        }
        KnowledgeTopic topic = KnowledgeTopic.fromExternalValue(matcher.group(1));
        return topic == null ? null : topic.getExternalValue();
    }

    /** {@code faq} or {@code policy} for a document with a topic; null when it has none. */
    public static String typeOf(String documentName, String topic) {
        if (topic == null) {
            return null;
        }
        return KB_FAQ_PATTERN.matcher(documentName).find() ? "faq" : "policy";
    }
}
