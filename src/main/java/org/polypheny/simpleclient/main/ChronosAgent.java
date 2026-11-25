/*
 * The MIT License (MIT)
 *
 * Copyright (c) 2019-2022 The Polypheny Project
 *
 * Permission is hereby granted, free of charge, to any person obtaining a
 * copy of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package org.polypheny.simpleclient.main;

import ch.unibas.dmi.dbis.chronos.agent.AbstractChronosAgent;
import ch.unibas.dmi.dbis.chronos.agent.ChronosHttpClient;
import ch.unibas.dmi.dbis.chronos.agent.ChronosHttpClient.ChronosLogHandler;
import ch.unibas.dmi.dbis.chronos.agent.ChronosHttpClient.JobStatus;
import ch.unibas.dmi.dbis.chronos.agent.ChronosJob;
import ch.unibas.dmi.dbis.chronos.agent.ExecutionException;
import com.google.gson.JsonParser;
import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.function.BiFunction;
import java.util.function.Function;
import lombok.extern.slf4j.Slf4j;
import org.polypheny.simpleclient.QueryMode;
import org.polypheny.simpleclient.scenario.AbstractConfig;
import org.polypheny.simpleclient.scenario.coms.Coms;
import org.polypheny.simpleclient.scenario.coms.ComsConfig;
import org.polypheny.simpleclient.scenario.docbench.DocBench;
import org.polypheny.simpleclient.scenario.docbench.DocBenchConfig;
import org.polypheny.simpleclient.scenario.gavel.Gavel;
import org.polypheny.simpleclient.scenario.gavel.GavelConfig;
import org.polypheny.simpleclient.scenario.graph.GraphBench;
import org.polypheny.simpleclient.scenario.graph.GraphBenchConfig;
import org.polypheny.simpleclient.scenario.knnbench.KnnBench;
import org.polypheny.simpleclient.scenario.knnbench.KnnBenchConfig;
import org.polypheny.simpleclient.scenario.multibench.MultiBench;
import org.polypheny.simpleclient.scenario.multibench.MultiBenchConfig;
import org.polypheny.simpleclient.scenario.multimedia.MultimediaBench;
import org.polypheny.simpleclient.scenario.multimedia.MultimediaConfig;
import org.polypheny.simpleclient.scenario.oltpbench.auctionmark.AuctionMark;
import org.polypheny.simpleclient.scenario.oltpbench.auctionmark.AuctionMarkConfig;
import org.polypheny.simpleclient.scenario.oltpbench.smallbank.SmallBank;
import org.polypheny.simpleclient.scenario.oltpbench.smallbank.SmallBankConfig;
import org.polypheny.simpleclient.scenario.oltpbench.tpcc.Tpcc;
import org.polypheny.simpleclient.scenario.oltpbench.tpcc.TpccConfig;
import org.polypheny.simpleclient.scenario.oltpbench.tpch.Tpch;
import org.polypheny.simpleclient.scenario.oltpbench.tpch.TpchConfig;
import org.polypheny.simpleclient.scenario.oltpbench.ycsb.Ycsb;
import org.polypheny.simpleclient.scenario.oltpbench.ycsb.YcsbConfig;

@Slf4j
public class ChronosAgent extends AbstractChronosAgent {

    public static final boolean STORE_INDIVIDUAL_QUERY_TIMES = false;
    public final String[] supports;

    @FunctionalInterface
    private interface BenchmarkFactory {
        BenchmarkRun create( Map<String, String> settings, File output,
                BiFunction<Integer, Integer, ProgressReporter> progress ) throws Exception;
    }

    private final Map<String, BenchmarkFactory> benchmarks;
    private final ChronosHttpClient statusClient;
    private final boolean writeCsv;
    private final ScenarioBenchmarkRun.ControlConnection controlConnection;
    private volatile BenchmarkRun currentRun;
    private volatile boolean jobFailed;

    public ChronosAgent( InetAddress address, int port, boolean secure, boolean useHostname, String environment,
            String[] supports, boolean writeCsv, boolean dumpQueryList, String buildServer ) {
        super( address, port, secure, useHostname, environment );
        this.supports = supports;
        this.writeCsv = writeCsv;
        controlConnection = new ScenarioBenchmarkRun.ControlConnection( buildServer );
        statusClient = new ChronosHttpClient( address, port, secure, useHostname, environment );
        benchmarks = Map.ofEntries(
                Map.entry( "gavel", (settings, output, progress) -> scenarioRun( settings, output, progress,
                        GavelConfig::new, (executor, config, mode) -> new Gavel( executor, config, true, dumpQueryList, mode ) ) ),
                Map.entry( "coms", (settings, output, progress) -> scenarioRun( settings, output, progress,
                        ComsConfig::new, (executor, config, mode) -> new Coms( executor, config, true, dumpQueryList, mode, -1 ) ) ),
                Map.entry( "knnBench", (settings, output, progress) -> scenarioRun( settings, output, progress,
                        KnnBenchConfig::new, (executor, config, mode) -> new KnnBench( executor, config, true, dumpQueryList ) ) ),
                Map.entry( "multimedia", (settings, output, progress) -> scenarioRun( settings, output, progress,
                        MultimediaConfig::new, (executor, config, mode) -> new MultimediaBench( executor, config, true, dumpQueryList ) ) ),
                Map.entry( "graph", (settings, output, progress) -> scenarioRun( settings, output, progress,
                        GraphBenchConfig::new, (executor, config, mode) -> new GraphBench( executor, config, true, dumpQueryList ) ) ),
                Map.entry( "docbench", (settings, output, progress) -> scenarioRun( settings, output, progress,
                        DocBenchConfig::new, (executor, config, mode) -> new DocBench( executor, config, true, dumpQueryList ) ) ),
                Map.entry( "multibench", (settings, output, progress) -> scenarioRun( settings, output, progress,
                        MultiBenchConfig::new, (executor, config, mode) -> new MultiBench( executor, config, true, dumpQueryList ) ) ),
                Map.entry( "auctionmark", (settings, output, progress) -> scenarioRun( settings, output, progress,
                        AuctionMarkConfig::new, (executor, config, mode) -> new AuctionMark( executor, config, dumpQueryList, mode ) ) ),
                Map.entry( "smallbank", (settings, output, progress) -> scenarioRun( settings, output, progress,
                        SmallBankConfig::new, (executor, config, mode) -> new SmallBank( executor, config, dumpQueryList, mode ) ) ),
                Map.entry( "tpcc", (settings, output, progress) -> scenarioRun( settings, output, progress,
                        TpccConfig::new, (executor, config, mode) -> new Tpcc( executor, config, dumpQueryList, mode ) ) ),
                Map.entry( "tpch", (settings, output, progress) -> scenarioRun( settings, output, progress,
                        TpchConfig::new, (executor, config, mode) -> new Tpch( executor, config, dumpQueryList, mode ) ) ),
                Map.entry( "ycsb", (settings, output, progress) -> scenarioRun( settings, output, progress,
                        YcsbConfig::new, (executor, config, mode) -> new Ycsb( executor, config, dumpQueryList, mode ) ) ),
                Map.entry( "ycsb-external", (settings, output, progress) -> {
                    var run = new YcsbBenchmarkJob( Path.of( "docker/ycsb/experiment.properties" ) );
                    run.configureRun( settings, output, buildServer );
                    return run;
                } ),
                Map.entry( "ch2-external", (settings, output, progress) -> {
                    var run = new Ch2BenchmarkJob( Path.of( "docker/ch2/experiment.properties" ) );
                    run.configureRun( settings, output, buildServer );
                    return run;
                } ) );
    }

    private <C extends AbstractConfig> BenchmarkRun scenarioRun( Map<String, String> settings, File output,
            BiFunction<Integer, Integer, ProgressReporter> progress, Function<Map<String, String>, C> configFactory,
            ScenarioBenchmarkRun.Factory<C> scenarioFactory ) {
        String mode = settings.get( "queryMode" );
        if ( mode == null ) {
            throw new IllegalArgumentException( "Query mode not specified" );
        }
        QueryMode queryMode = switch ( mode ) {
            case "Table" -> QueryMode.TABLE;
            case "View" -> QueryMode.VIEW;
            case "Materialized" -> QueryMode.MATERIALIZED;
            default -> throw new IllegalArgumentException( "Unknown query mode: " + mode );
        };
        C config = configFactory.apply( settings );
        return new ScenarioBenchmarkRun( settings, config,
                executor -> scenarioFactory.create( executor, config, queryMode ), output, progress, writeCsv, controlConnection );
    }

    @Override
    protected String[] getSupportedSystemNames() {
        return supports;
    }

    @Override
    protected Properties executePhases( ChronosJob job, File input, File output ) throws ExecutionException {
        jobFailed = false;
        currentRun = null;
        try {
            Map<String, String> settings = readSettings( job );
            BenchmarkFactory factory = benchmarks.get( settings.getOrDefault( "scenario", "" ) );
            if ( factory == null ) {
                throw new IllegalArgumentException( "Unknown scenario: " + settings.get( "scenario" ) );
            }
            BenchmarkRun run = factory.create( settings, output,
                    (threads, base) -> new ChronosProgressReporter( job, this, threads, base ) );
            currentRun = run;
            return run.run( job.id, () -> {
                if ( run.requiresCompleteLifecycle() && (job.phases & (ChronosJob.EXCLUDE_PREPARE_PHASE
                        | ChronosJob.EXCLUDE_EXECUTE_PHASE | ChronosJob.EXCLUDE_ANALYZE_PHASE)) != 0 ) {
                    throw new IllegalArgumentException( "This benchmark requires prepare, execute and analyze phases" );
                }
                return super.executePhases( job, input, output );
            } );
        } catch ( Exception failure ) {
            jobFailed = true;
            throw new ExecutionException( "Benchmark failed", failure );
        }
    }

    @Override
    protected Object prepare( ChronosJob job, File input, File output, Properties results, Object previous ) throws ExecutionException {
        try {
            Files.writeString( output.toPath().resolve( "node.hostname" ), InetAddress.getLocalHost().getHostName() );
        } catch ( IOException e ) {
            throw new ExecutionException( "Error while getting hostname", e );
        }
        try {
            String version = getClass().getPackage().getImplementationVersion();
            Files.writeString( output.toPath().resolve( "client.version" ), version == null ? "Unknown" : version );
        } catch ( IOException e ) {
            log.error( "Error while logging simple client version", e );
        }
        return executePhase( run -> run.prepare() );
    }

    @Override
    protected Object warmUp( ChronosJob job, File input, File output, Properties results, Object previous ) throws ExecutionException {
        return executePhase( run -> run.warmUp( results ) );
    }

    @Override
    protected Object execute( ChronosJob job, File input, File output, Properties results, Object previous ) throws ExecutionException {
        return executePhase( run -> run.execute( results ) );
    }

    @Override
    protected Object analyze( ChronosJob job, File input, File output, Properties results, Object previous ) throws ExecutionException {
        return executePhase( run -> run.analyze( results ) );
    }

    @Override
    protected Object clean( ChronosJob job, File input, File output, Properties results, Object previous ) throws ExecutionException {
        try {
            currentRun.close();
            return null;
        } catch ( Exception e ) {
            throw new ExecutionException( "Could not clean benchmark resources", e );
        }
    }

    @FunctionalInterface
    private interface Phase {
        void execute( BenchmarkRun run ) throws Exception;
    }

    private Object executePhase( Phase phase ) throws ExecutionException {
        try {
            phase.execute( currentRun );
            return null;
        } catch ( InterruptedException e ) {
            Thread.currentThread().interrupt();
            throw new ExecutionException( "Benchmark interrupted", e );
        } catch ( Exception e ) {
            throw new ExecutionException( "Benchmark phase failed", e );
        }
    }

    @Override
    protected void copyResults( ChronosJob job, File output ) throws IOException {
        currentRun.copyResults( output );
    }

    public boolean hasFailed() {
        return jobFailed;
    }

    @Override
    protected void aborted( ChronosJob job ) {
        jobFailed = true;
        BenchmarkRun run = currentRun;
        if ( run != null && run.abort( getSingleJobId() != null ) ) {
            shutdown();
        }
    }

    @Override
    protected void failed( ChronosJob job ) {
        jobFailed = true;
        BenchmarkRun run = currentRun;
        if ( run != null && run.wasAborted() ) {
            // Chronos treats wrapped phase interruptions as failures. Preserve cancellation status.
            boolean interrupted = Thread.interrupted();
            try {
                statusClient.setStatus( job, JobStatus.ABORTED );
            } finally {
                if ( interrupted ) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    public Map<String, String> parseConfig( ChronosJob job ) {
        try {
            return readSettings( job );
        } catch ( ExecutionException e ) {
            throw new IllegalArgumentException( "Exception while parsing cdl", e );
        }
    }

    private static Map<String, String> readSettings( ChronosJob job ) throws ExecutionException {
        if ( !job.cdl.stripLeading().startsWith( "{" ) ) {
            return new HashMap<>( job.getParsedCdl() );
        }
        Map<String, String> settings = new HashMap<>();
        for ( var entry : JsonParser.parseString( job.cdl ).getAsJsonObject().entrySet() ) {
            if ( !entry.getValue().isJsonPrimitive() ) {
                throw new IllegalArgumentException( "Expected scalar job parameter: " + entry.getKey() );
            }
            settings.put( entry.getKey(), entry.getValue().getAsString() );
        }
        return settings;
    }

    @Override
    protected void addChronosLogHandler( ChronosLogHandler handler ) {
        ChronosLog4JAppender.setChronosLogHandler( handler );
    }

    @Override
    protected void removeChronosLogHandler( ChronosLogHandler handler ) {
        ChronosLog4JAppender.setChronosLogHandler( null );
    }

    void updateProgress( ChronosJob job, int progress ) {
        setProgress( job, (byte) progress );
    }

}
