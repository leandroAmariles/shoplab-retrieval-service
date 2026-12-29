package com.shoplab.retrieval.blockhound;

import org.junit.platform.launcher.LauncherSession;
import org.junit.platform.launcher.LauncherSessionListener;
import reactor.blockhound.BlockHound;

/** Installs BlockHound once for the whole test run, so every test, including the Spring ones, is guarded. */
public class BlockHoundSessionListener implements LauncherSessionListener {

    @Override
    public void launcherSessionOpened(LauncherSession session) {
        BlockHound.install(new HelpdeskBlockHoundIntegration());
        // The first use of the tracing context reads its storage provider from the jar. If that first use were on the
        // event loop of the database driver, the detector would stop it and the class would stay broken for the whole
        // JVM, so it is initialised here, on the launcher thread. Production has no detector; this adds no allowance.
        io.opentelemetry.context.Context.current();
    }
}
