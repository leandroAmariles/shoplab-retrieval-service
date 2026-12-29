package com.shoplab.retrieval.blockhound;

import java.util.Map;
import reactor.blockhound.BlockHound;
import reactor.blockhound.integration.BlockHoundIntegration;

/**
 * Allowances of the blocking-call detector: each one names the exact class and method and says why it is accepted.
 * Never allow a whole package or a wildcard, and nothing from JDBC: the code of the R2DBC adapters never blocks, and
 * the legacy JDBC adapters run on the elastic scheduler (specs/LAB-111, research R6; specs/LAB-138).
 *
 * <ul>
 * <li>{@code MimeTypeUtils#generateMultipartBoundary}: Spring draws the random boundary of a multipart body.</li>
 * <li>{@code JvmBuiltInsPackageFragmentProvider#findPackage}: the model gateway client (openai-java) uses Kotlin
 * reflection to read the request on its first call, and kotlin-reflect then loads its built-in metadata from its own
 * jar, once per JVM (LAB-84). It is a one-time read of a classpath resource, not I/O that grows with load; without
 * it the first chat request of a JVM fails whenever no earlier test or request has warmed it up on another
 * thread.</li>
 * <li>{@code NativePRNG$RandomIO#implNextBytes}: on Linux the JDK draws secure random bytes from
 * {@code /dev/urandom}, and the SCRAM client of {@code r2dbc-postgresql} does it on the event loop while it
 * authenticates a new connection (LAB-135). It is one short read of the operating system, it cannot be moved out of
 * that caller, and it does not happen on Windows. The permission is the one exact method of the JDK that does the
 * read.</li>
 * </ul>
 */
public class HelpdeskBlockHoundIntegration implements BlockHoundIntegration {

    /** Exact class to exact method that may block; the reason of each is in the class comment. */
    static final Map<String, String> ALLOWED_BLOCKING_CALLS = Map.of(
            "org.springframework.util.MimeTypeUtils", "generateMultipartBoundary",
            "kotlin.reflect.jvm.internal.impl.builtins.jvm.JvmBuiltInsPackageFragmentProvider", "findPackage",
            "sun.security.provider.NativePRNG$RandomIO", "implNextBytes");

    @Override
    public void applyTo(BlockHound.Builder builder) {
        ALLOWED_BLOCKING_CALLS.forEach(builder::allowBlockingCallsInside);
    }
}
