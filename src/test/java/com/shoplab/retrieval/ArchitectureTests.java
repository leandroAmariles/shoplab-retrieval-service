package com.shoplab.retrieval;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.shoplab.retrieval.architecture.ReactivePersistenceArchitectureRules;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The rules the module had in the monolith, plus the one of an extracted service (ADR-0015, ADR-0031). */
class ArchitectureTests {

    private static final JavaClasses CLASSES = new ClassFileImporter()
            .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
            .importPackages("com.shoplab.retrieval");

    @Test
    void theDomainDoesNotKnowProvidersMessagingPersistenceOrReactor() {
        noClasses().that().resideInAPackage("com.shoplab.retrieval.domain..")
                .should().dependOnClassesThat().resideInAnyPackage("org.springframework.ai..", "org.apache.kafka..",
                        "jakarta.persistence..", "reactor..", "..infrastructure..", "..application..")
                .check(CLASSES);
    }

    @Test
    void theApplicationLayerDoesNotUseAdapters() {
        noClasses().that().resideInAPackage("com.shoplab.retrieval.application..")
                .should().dependOnClassesThat().resideInAPackage("com.shoplab.retrieval.infrastructure..")
                .check(CLASSES);
    }

    @Test
    void nothingComesFromTheMonolith() {
        noClasses().should().dependOnClassesThat().resideInAPackage("com.shoplab.helpdesk..").check(CLASSES);
    }

    @Test
    void nothingDependsOnCatalogServiceInternals() {
        noClasses().should().dependOnClassesThat().resideInAPackage("com.shoplab.catalog..").check(CLASSES);
    }

    /**
     * Nothing touches JDBC except Flyway and the legacy adapters kept for the {@code jdbc} mode (ADR-0041), so the
     * R2DBC adapters and the embedding client stay checked. These exceptions go with the legacy adapters (LAB-142).
     */
    @Test
    void nothingTouchesJdbcOutsideFlywayAndTheLegacyAdapters() {
        ReactivePersistenceArchitectureRules.noJdbcOutsideFlyway(
                List.of("..infrastructure.out.persistence.jdbc..", "..shared.infrastructure.out.blocking.."),
                List.of("DatabaseConfig")).check(CLASSES);
    }

    /** The R2DBC adapters and the embedding client are reactive all the way: they never hop to another scheduler. */
    @Test
    void theReactiveAdaptersDoNotUseSchedulers() {
        noClasses().that().resideInAnyPackage("..infrastructure.out.persistence..", "..infrastructure.out.embedding..")
                .and().resideOutsideOfPackage("..infrastructure.out.persistence.jdbc..")
                .should().dependOnClassesThat().haveFullyQualifiedName("reactor.core.scheduler.Schedulers")
                .check(CLASSES);
    }

    /** The legacy adapters are reached through their ports and the persistence mode, never by name. */
    @Test
    void nothingOutsideTheLegacyJdbcPackageDependsOnIt() {
        noClasses().that().resideOutsideOfPackage("..infrastructure.out.persistence.jdbc..")
                .should().dependOnClassesThat().resideInAPackage("..infrastructure.out.persistence.jdbc..")
                .because("only the ports and shoplab.persistence.mode choose between JDBC and R2DBC adapters")
                .check(CLASSES);
    }
}
