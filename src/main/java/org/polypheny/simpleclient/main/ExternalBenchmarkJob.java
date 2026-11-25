package org.polypheny.simpleclient.main;

import java.io.File;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.commons.io.FileUtils;
import org.polypheny.simpleclient.main.ExternalBenchmarkPhases.Phase;
import org.polypheny.simpleclient.scenario.external.ExternalConfig;

abstract class ExternalBenchmarkJob implements BenchmarkRun {

    private final String benchmark;
    protected final Path configFile;
    protected ExternalDockerEnvironment docker;
    private File outputDirectory;
    private ExternalConfig config;
    private Properties measurements;
    private Map<String, String> settings;
    private Path archive;
    private String buildServer;
    private String pdbBranch;
    private String pdbCommit;
    private volatile Thread executionThread;
    private volatile boolean abortRequested;

    ExternalBenchmarkJob( String benchmark, Path configFile ) {
        this.benchmark = benchmark;
        this.configFile = configFile.toAbsolutePath().normalize();
    }

    void configureRun( Map<String, String> settings, File output, String buildServer ) throws IOException {
        this.settings = new HashMap<>( settings );
        this.buildServer = buildServer;
        pdbBranch = this.settings.remove( "pdbBranch" );
        pdbCommit = this.settings.remove( "pdbCommit" );
        if ( buildServer != null && (pdbBranch == null || pdbBranch.isBlank()) ) {
            throw new IllegalArgumentException( "--buildserver requires pdbBranch in the Chronos job" );
        }
        if ( buildServer == null && (pdbBranch != null || pdbCommit != null) ) {
            throw new IllegalArgumentException( "pdbBranch and pdbCommit require --buildserver for Docker benchmarks" );
        }
        outputDirectory = output;
    }

    @Override
    public Properties run( int jobId, Phases phases ) throws Exception {
        executionThread = Thread.currentThread();
        abortRequested = false;
        docker = new ExternalDockerEnvironment( benchmark, outputDirectory.toPath() );
        archive = Path.of( "results", "chronos-" + benchmark, "job-" + jobId + "-" + docker.id ).toAbsolutePath();
        try {
            Properties results;
            try ( this ) {
                String scenario = benchmark + "-external";
                if ( !scenario.equals( settings.remove( "scenario" ) ) || !(scenario + "-polypheny").equals( settings.remove( "store" ) ) ) {
                    throw new IllegalArgumentException( "Expected scenario=" + scenario + " and store=" + scenario + "-polypheny" );
                }
                settings.remove( "run" );
                config = configure( settings, namespace() );
                results = phases.execute();
                archiveTechnicalDurations( results );
            }
            copyResults( outputDirectory );
            return results;
        } catch ( Exception failure ) {
            abortRequested |= Thread.currentThread().isInterrupted();
            try ( var writer = new PrintWriter( Files.newBufferedWriter( outputDirectory.toPath().resolve( "failure.txt" ) ) ) ) {
                failure.printStackTrace( writer );
            } catch ( IOException writeFailure ) {
                failure.addSuppressed( writeFailure );
            }
            try {
                copyResults( outputDirectory );
            } catch ( IOException archiveFailure ) {
                failure.addSuppressed( archiveFailure );
            }
            throw new IllegalStateException( "Benchmark failed; local results: " + archive, failure );
        } finally {
            executionThread = null;
        }
    }

    @Override
    public void copyResults( File output ) throws IOException {
        FileUtils.copyDirectory( output, archive.toFile() );
    }

    private void archiveTechnicalDurations( Properties results ) throws IOException {
        Properties durations = new Properties();
        for ( String key : List.of( "internal.durations.analyze", "internal.durations.clean" ) ) {
            String duration = results.getProperty( key );
            if ( duration != null ) {
                durations.setProperty( key, duration );
            }
        }
        if ( !durations.isEmpty() ) {
            try ( var writer = Files.newBufferedWriter( outputDirectory.toPath().resolve( "phase-durations.properties" ) ) ) {
                durations.store( writer, "Analysis and cleanup durations (ms)" );
            }
            durations.keySet().forEach( results::remove );
        }
    }

    @Override
    public boolean abort( boolean singleJob ) {
        abortRequested = true;
        Thread thread = executionThread;
        if ( thread != null ) {
            thread.interrupt();
        }
        return true;
    }

    @Override
    public boolean wasAborted() {
        return abortRequested;
    }

    @Override
    public boolean requiresCompleteLifecycle() {
        return true;
    }

    @Override
    public void prepare() throws IOException, InterruptedException {
        startEnvironment();
        runPhases( List.of( Phase.SETUP, Phase.LOAD ), outputDirectory.toPath() );
    }

    @Override
    public void warmUp( Properties results ) throws IOException {
        if ( config.warmupTime > 0 ) {
            runPhases( List.of( Phase.WARMUP ), outputDirectory.toPath() );
        }
    }

    @Override
    public void execute( Properties results ) throws IOException {
        long start = System.nanoTime();
        measurements = runPhases( List.of( Phase.RUN ), outputDirectory.toPath() );
        results.put( "runtime", System.nanoTime() - start );
    }

    @Override
    public void analyze( Properties results ) {
        for ( String key : measurements.stringPropertyNames() ) {
            if ( includeMeasurement( key, measurements ) ) {
                results.put( key, Double.parseDouble( measurements.getProperty( key ) ) );
            }
        }
    }

    @Override
    public void close() throws IOException {
        if ( docker != null ) {
            docker.close();
        }
    }

    void runLocal( Path output ) throws IOException {
        Path directory = output.toAbsolutePath().normalize();
        Files.createDirectories( directory );
        try ( var files = Files.list( directory ) ) {
            if ( files.findAny().isPresent() ) {
                throw new IllegalArgumentException( "Managed runs need an empty output directory: " + directory );
            }
        }

        Thread runThread = Thread.currentThread();
        CountDownLatch cleanupDone = new CountDownLatch( 1 );
        Thread shutdownHook = new Thread( () -> {
            runThread.interrupt();
            try {
                cleanupDone.await( 90, TimeUnit.SECONDS );
            } catch ( InterruptedException e ) {
                Thread.currentThread().interrupt();
            }
        }, "local-benchmark-shutdown" );
        Runtime.getRuntime().addShutdownHook( shutdownHook );
        try ( this ) {
            outputDirectory = directory.toFile();
            docker = new ExternalDockerEnvironment( benchmark, directory );
            config = configure( new HashMap<>( Map.of( "dataStore", "mongodb" ) ), namespace() );
            prepare();
            warmUp( new Properties() );
            execute( new Properties() );
        } catch ( InterruptedException e ) {
            Thread.currentThread().interrupt();
            throw new IOException( "Local benchmark interrupted", e );
        } finally {
            cleanupDone.countDown();
            try {
                Runtime.getRuntime().removeShutdownHook( shutdownHook );
            } catch ( IllegalStateException ignored ) {
                // JVM shutdown is already in progress.
            }
        }
    }

    private String namespace() {
        return benchmark + "_" + docker.id.replace( "-", "_" );
    }

    protected abstract boolean includeMeasurement( String key, Properties measurements );

    protected abstract ExternalConfig configure( Map<String, String> settings, String namespace ) throws IOException;

    protected void startDocker( ExternalConfig config ) throws IOException, InterruptedException {
        docker.startMongoBackedPolypheny( config, buildServer, pdbBranch, pdbCommit );
    }

    protected abstract void startEnvironment() throws IOException, InterruptedException;

    protected abstract Properties runPhases( List<Phase> phases, Path outputDirectory ) throws IOException;
}
