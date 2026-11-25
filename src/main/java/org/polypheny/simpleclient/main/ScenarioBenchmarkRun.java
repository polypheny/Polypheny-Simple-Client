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

import java.io.File;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;
import org.polypheny.control.client.ClientData;
import org.polypheny.control.client.ClientType;
import org.polypheny.control.client.LogHandler;
import org.polypheny.simpleclient.QueryMode;
import org.polypheny.simpleclient.cli.ChronosCommand;
import org.polypheny.simpleclient.executor.Executor.DatabaseInstance;
import org.polypheny.simpleclient.executor.Executor;
import org.polypheny.simpleclient.executor.MonetdbExecutor.MonetdbExecutorFactory;
import org.polypheny.simpleclient.executor.MonetdbExecutor.MonetdbInstance;
import org.polypheny.simpleclient.executor.OltpBenchPolyphenyDbExecutor.OltpBenchPolyphenyDbExecutorFactory;
import org.polypheny.simpleclient.executor.OltpBenchPolyphenyDbExecutor.OltpBenchPolyphenyInstance;
import org.polypheny.simpleclient.executor.OltpBenchPostgresExecutor.OltpBenchPostgresExecutorFactory;
import org.polypheny.simpleclient.executor.PolyphenyConnector;
import org.polypheny.simpleclient.executor.PolyphenyDbCypherExecutor.PolyphenyDbCypherExecutorFactory;
import org.polypheny.simpleclient.executor.PolyphenyDbExecutor.PolyphenyDbInstance;
import org.polypheny.simpleclient.executor.PolyphenyDbExecutor.StatusGatherer.PolyphenyFullStatus;
import org.polypheny.simpleclient.executor.PolyphenyDbExecutor.StatusGatherer.PolyphenyStatus;
import org.polypheny.simpleclient.executor.PolyphenyDbExecutor.StatusGatherer;
import org.polypheny.simpleclient.executor.PolyphenyDbExecutor;
import org.polypheny.simpleclient.executor.PolyphenyDbJdbcExecutor.PolyphenyDbJdbcExecutorFactory;
import org.polypheny.simpleclient.executor.PolyphenyDbMongoQlExecutor.PolyphenyDbMongoQlExecutorFactory;
import org.polypheny.simpleclient.executor.PolyphenyDbMultiExecutorFactory;
import org.polypheny.simpleclient.executor.PolyphenyDbRestExecutor.PolyphenyDbRestExecutorFactory;
import org.polypheny.simpleclient.executor.PolyphenyLocalConnector;
import org.polypheny.simpleclient.executor.PolyphenyRemoteConnector;
import org.polypheny.simpleclient.executor.PolyphenyVersionSwitch;
import org.polypheny.simpleclient.executor.PostgresExecutor.PostgresExecutorFactory;
import org.polypheny.simpleclient.executor.PostgresExecutor.PostgresInstance;
import org.polypheny.simpleclient.executor.SurrealDBExecutor.SurrealDBExecutorFactory;
import org.polypheny.simpleclient.executor.SurrealDBExecutor.SurrealDbInstance;
import org.polypheny.simpleclient.scenario.AbstractConfig;
import org.polypheny.simpleclient.scenario.Scenario;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Slf4j
final class ScenarioBenchmarkRun implements BenchmarkRun {

    @FunctionalInterface
    interface Factory<C extends AbstractConfig> {
        Scenario create( Executor.ExecutorFactory executorFactory, C config, QueryMode queryMode );
    }

    private final Map<String, String> settings;
    private final AbstractConfig config;
    private final Function<Executor.ExecutorFactory, Scenario> scenarioFactory;
    private final File outputDirectory;
    private final BiFunction<Integer, Integer, ProgressReporter> progress;
    private final boolean writeCsv;
    private final Supplier<PolyphenyConnector> controlConnection;
    private PolyphenyConnector polyphenyControlConnector;
    private Scenario scenario;
    private DatabaseInstance databaseInstance;
    private String dockerContainerName;

    ScenarioBenchmarkRun( Map<String, String> settings, AbstractConfig config, Function<Executor.ExecutorFactory, Scenario> scenarioFactory,
            File outputDirectory, BiFunction<Integer, Integer, ProgressReporter> progress, boolean writeCsv, Supplier<PolyphenyConnector> controlConnection ) {
        this.settings = Map.copyOf( settings );
        this.config = config;
        this.scenarioFactory = scenarioFactory;
        this.outputDirectory = outputDirectory;
        this.progress = progress;
        this.writeCsv = writeCsv;
        this.controlConnection = controlConnection;
    }

    /** The control library owns reconnect threads but exposes no close API. Reuse one connection per agent. */
    static final class ControlConnection implements Supplier<PolyphenyConnector> {
        private final String buildServer;
        private PolyphenyConnector polyphenyControlConnector;

        ControlConnection( String buildServer ) {
            this.buildServer = buildServer;
        }

        @Override
        public synchronized PolyphenyConnector get() {
            if ( polyphenyControlConnector != null ) {
                return polyphenyControlConnector;
            }
            try {
                LogHandler logHandler = new LogHandler() {
                    private final Logger CONTROL_MESSAGES_LOGGER = LoggerFactory.getLogger( "CONTROL_MESSAGES_LOGGER" );

                    @Override
                    public void handleLogMessage( String message ) {
                        CONTROL_MESSAGES_LOGGER.info( message );
                    }

                    @Override
                    public void handleStartupMessage( String message ) {
                        CONTROL_MESSAGES_LOGGER.info( message );
                    }

                    @Override
                    public void handleShutdownMessage( String message ) {
                        CONTROL_MESSAGES_LOGGER.info( message );
                    }

                    @Override
                    public void handleRestartMessage( String message ) {
                        CONTROL_MESSAGES_LOGGER.info( message );
                    }

                    @Override
                    public void handleUpdateMessage( String message ) {
                        CONTROL_MESSAGES_LOGGER.info( message );
                    }

                };

                ClientData clientData = new ClientData( ClientType.BENCHMARKER, ChronosCommand.controlUsername, ChronosCommand.controlPassword );
                if ( buildServer != null ) {
                    polyphenyControlConnector = new PolyphenyLocalConnector( buildServer, logHandler );
                } else {
                    polyphenyControlConnector = new PolyphenyRemoteConnector( ChronosCommand.hostname + ":8070", clientData, logHandler );
                }
            } catch ( URISyntaxException e ) {
                throw new IllegalArgumentException( "Could not connect to Polypheny Control", e );
            }
            return polyphenyControlConnector;
        }
    }

    @Override
    public void prepare() {
        polyphenyControlConnector = controlConnection.get();
        // Create Executor Factory
        Executor.ExecutorFactory executorFactory;
        switch ( settings.get( "store" ) ) {
            case "polypheny":
                executorFactory = new PolyphenyDbMultiExecutorFactory( ChronosCommand.hostname );
                break;
            case "polypheny-jdbc":
                executorFactory = new PolyphenyDbJdbcExecutorFactory( ChronosCommand.hostname, Boolean.parseBoolean( settings.get( "prepareStatements" ) ) );
                break;
            case "polypheny-rest":
                executorFactory = new PolyphenyDbRestExecutorFactory( ChronosCommand.hostname );
                break;
            case "polypheny-mongoql":
                executorFactory = new PolyphenyDbMongoQlExecutorFactory( ChronosCommand.hostname );
                break;
            case "polypheny-cypher":
                executorFactory = new PolyphenyDbCypherExecutorFactory( ChronosCommand.hostname );
                break;
            case "surrealdb":
                executorFactory = new SurrealDBExecutorFactory( ChronosCommand.hostname, "8989", true );
                break;
            case "postgres":
                dockerContainerName = DockerLauncher.launch( "postgres", "polypheny/postgres:latest", Map.of( "POSTGRES_PASSWORD", "postgres" ), List.of( 5432 ), () -> PostgresInstance.tryConnect( ChronosCommand.hostname ) );
                executorFactory = new PostgresExecutorFactory( ChronosCommand.hostname, Boolean.parseBoolean( settings.get( "prepareStatements" ) ) );
                break;
            case "monetdb":
                executorFactory = new MonetdbExecutorFactory( ChronosCommand.hostname, Boolean.parseBoolean( settings.get( "prepareStatements" ) ) );
                break;
            case "oltpbench-polypheny":
                executorFactory = new OltpBenchPolyphenyDbExecutorFactory( ChronosCommand.hostname );
                break;
            case "oltpbench-postgres":
                dockerContainerName = DockerLauncher.launch( "oltpbench-postgres", "polypheny/postgres:latest", Map.of( "POSTGRES_PASSWORD", "postgres" ), List.of( 5432 ), () -> PostgresInstance.tryConnect( ChronosCommand.hostname ) );
                executorFactory = new OltpBenchPostgresExecutorFactory( ChronosCommand.hostname );
                break;
            default:
                throw new RuntimeException( "Unknown system: " + settings.get( "store" ) );
        }

        scenario = scenarioFactory.apply( executorFactory );
        // Stop Polypheny
        polyphenyControlConnector.stopPolypheny();
        try {
            TimeUnit.SECONDS.sleep( 3 );
        } catch ( InterruptedException e ) {
            throw new RuntimeException( "Unexpected interrupt", e );
        }

        switch ( config.system ) {
            case "polypheny":
            case "polypheny-jdbc":
            case "polypheny-rest":
            case "polypheny-mongoql":
            case "polypheny-cypher":
                PolyphenyDbExecutor.storeNames.clear();
                databaseInstance = new PolyphenyDbInstance( polyphenyControlConnector, executorFactory, outputDirectory, config );
                scenario.createSchema( databaseInstance, true );
                break;
            case "oltpbench-polypheny":
                PolyphenyDbExecutor.storeNames.clear();
                databaseInstance = new OltpBenchPolyphenyInstance( polyphenyControlConnector, executorFactory, outputDirectory, config );
                scenario.createSchema( databaseInstance, true );
                break;
            case "postgres":
            case "oltpbench-postgres":
                databaseInstance = new PostgresInstance();
                scenario.createSchema( databaseInstance, false );
                break;
            case "monetdb":
                databaseInstance = new MonetdbInstance();
                scenario.createSchema( databaseInstance, false );
                break;
            case "surrealdb":
                databaseInstance = new SurrealDbInstance( ChronosCommand.hostname, "8989" );
                scenario.createSchema( databaseInstance, false );
                break;
            default:
                throw new RuntimeException( "Unknown system: " + config.system );
        }

        if ( databaseInstance instanceof PolyphenyDbInstance polyphenyDbInstance ) {
            // Set workload monitoring
            polyphenyDbInstance.setWorkloadMonitoring( config.workloadMonitoringLoadingData );

            // Start Polypheny status data gathering
            if ( PolyphenyVersionSwitch.getInstance().hasStatusEndpoint ) {
                polyphenyDbInstance.getStatusGatherer().startStatusDataGathering( 60 );
            }
        }

        // Insert data
        log.info( "Inserting data..." );
        ProgressReporter progressReporter = progress.apply(
                scenario.getNumberOfInsertThreads(), config.progressReportBase );
        try {
            scenario.generateData( databaseInstance, progressReporter );
        } catch ( Exception e ) {
            databaseInstance.tearDown();
            throw e;
        }

        if ( databaseInstance instanceof PolyphenyDbInstance polyphenyDbInstance && config.restartAfterLoadingData ) {
            polyphenyDbInstance.restartPolypheny();
        }
    }

    @Override
    public void warmUp( Properties properties ) {
        try {
            if ( databaseInstance instanceof PolyphenyDbInstance polyphenyDbInstance ) {
                // Set workload monitoring
                polyphenyDbInstance.setWorkloadMonitoring( config.workloadMonitoringWarmup );

                // Enable icarus training -- to be removed
                if ( config.router != null && config.router.equals( "icarus" ) && PolyphenyVersionSwitch.getInstance().hasIcarusRoutingSettings ) {
                    polyphenyDbInstance.setIcarusRoutingTraining( true );
                }

                // Enable Post Cost Aggregation
                if ( config.postCostAggregation.equals( "onWarmup" ) && !PolyphenyVersionSwitch.getInstance().hasIcarusRoutingSettings ) {
                    polyphenyDbInstance.setPostCostAggregation( true );
                }

                // Wait a moment to give Polypheny-DB the chance to process all data points from data insertion
                try {
                    TimeUnit.MINUTES.sleep( 2 );
                } catch ( InterruptedException e ) {
                    throw new RuntimeException( "Unexpected interrupt", e );
                }
            }

            ProgressReporter progressReporter = progress.apply( 1, config.progressReportBase );
            scenario.warmUp( progressReporter );

            if ( databaseInstance instanceof PolyphenyDbInstance polyphenyDbInstance ) {
                // Wait a moment to give Polypheny-DB the chance to process all data points from warmup
                try {
                    TimeUnit.MINUTES.sleep( 1 );
                } catch ( InterruptedException e ) {
                    throw new RuntimeException( "Unexpected interrupt", e );
                }

                // Disable Post Cost Aggregation
                if ( config.postCostAggregation.equals( "onWarmup" ) && !PolyphenyVersionSwitch.getInstance().hasIcarusRoutingSettings ) {
                    polyphenyDbInstance.setPostCostAggregation( false );
                }

                // Disable icarus training  -- to be removed
                if ( config.router != null && config.router.equals( "icarus" ) && PolyphenyVersionSwitch.getInstance().hasIcarusRoutingSettings ) {
                    polyphenyDbInstance.setIcarusRoutingTraining( false );
                }
                PolyphenyFullStatus status = polyphenyDbInstance.getStatusGatherer().gatherFullOnce();
                properties.put( "pdbStatus_implementationCacheSize_after_warmup", status.implementationCacheSize() );
                properties.put( "pdbStatus_queryPlanCacheSize_after_warmup", status.queryPlanCacheSize() );
                properties.put( "pdbStatus_routingPlanCacheSize_after_warmup", status.routingPlanCacheSize() );
                properties.put( "pdbStatus_monitoringQueueSize_after_warmup", status.monitoringQueueSize() );
            }
        } catch ( Exception e ) {
            databaseInstance.tearDown();
            throw e;
        }
    }

    @Override
    public void execute( Properties properties ) {
        final CsvWriter csvWriter;
        if ( writeCsv ) {
            csvWriter = new CsvWriter( outputDirectory.getPath() + File.separator + "results.csv" );
        } else {
            csvWriter = null;
        }

        // Set workload monitoring
        if ( databaseInstance instanceof PolyphenyDbInstance polyphenyDbInstance ) {
            polyphenyDbInstance.setWorkloadMonitoring( config.workloadMonitoringExecutingWorkload );
        }

        int numberOfThreads = config.numberOfThreads;
        int maxNumberOfThreads = scenario.getExecutorFactory().getMaxNumberOfThreads();
        if ( maxNumberOfThreads > 0 && config.numberOfThreads > maxNumberOfThreads ) {
            numberOfThreads = maxNumberOfThreads;
            log.warn( "Limiting number of executor threads to {} threads (instead of {} as specified by the job)", numberOfThreads, config.numberOfThreads );
        }
        ProgressReporter progressReporter = progress.apply( numberOfThreads, config.progressReportBase );
        try {
            long runtime = scenario.execute( progressReporter, csvWriter, outputDirectory, numberOfThreads );
            properties.put( "runtime", runtime );
        } catch ( Exception e ) {
            databaseInstance.tearDown();
            throw e;
        }
    }

    @Override
    public void analyze( Properties properties ) {
        try {
            scenario.analyze( properties, outputDirectory );
        } catch ( Exception e ) {
            databaseInstance.tearDown();
            throw e;
        }

        if ( databaseInstance instanceof PolyphenyDbInstance polyphenyDbInstance && PolyphenyVersionSwitch.getInstance().hasStatusEndpoint ) {
            StatusGatherer statusGatherer = polyphenyDbInstance.getStatusGatherer();

            // Stop gathering
            List<PolyphenyStatus> statuses = statusGatherer.stopGathering();

            // Analyze and store readings
            List<Long> currentMemoryReadings = new ArrayList<>( statuses.size() );
            List<Integer> numOfActiveTrxReadings = new ArrayList<>( statuses.size() );
            List<Integer> monitoringQueueSizeReadings = new ArrayList<>( statuses.size() );
            for ( PolyphenyStatus status : statuses ) {
                currentMemoryReadings.add( status.currentMemory() );
                numOfActiveTrxReadings.add( status.numOfActiveTrx() );
                monitoringQueueSizeReadings.add( status.monitoringQueueSize() );
            }
            properties.put( "pdbStatus_currentMemory", currentMemoryReadings );
            properties.put( "pdbStatus_numOfActiveTrx", numOfActiveTrxReadings );
            properties.put( "pdbStatus_monitoringQueueSize", monitoringQueueSizeReadings );

            // Wait one minute for garbage collection to run
            try {
                TimeUnit.MINUTES.sleep( 1 );
            } catch ( InterruptedException e ) {
                throw new RuntimeException( "Unexpected interrupt", e );
            }

            // Do a final gathering
            try {
                PolyphenyFullStatus status = statusGatherer.gatherFullOnce();
                properties.put( "pdbStatus_uuid", status.uui() );
                properties.put( "pdbStatus_version", status.version() );
                properties.put( "pdbStatus_hash", status.hash() );
                properties.put( "pdbStatus_currentMemory_final", status.currentMemory() );
                properties.put( "pdbStatus_numOfActiveTrx_final", status.numOfActiveTrx() );
                properties.put( "pdbStatus_trxCount_final", status.trxCount() );
                properties.put( "pdbStatus_implementationCacheSize_final", status.implementationCacheSize() );
                properties.put( "pdbStatus_queryPlanCacheSize_final", status.queryPlanCacheSize() );
                properties.put( "pdbStatus_routingPlanCacheSize_final", status.routingPlanCacheSize() );
                properties.put( "pdbStatus_monitoringQueueSize_final", status.monitoringQueueSize() );
            } catch ( Exception e ) {
                log.error( "Unable to gather final status data from Polypheny", e );
            }
        }
    }

    @Override
    public void close() {
        databaseInstance.tearDown();
        if ( dockerContainerName != null ) {
            DockerLauncher.remove( dockerContainerName );
        }
    }

    @Override
    public boolean abort( boolean singleJob ) {
        if ( singleJob ) {
            try {
                if ( polyphenyControlConnector != null ) {
                    polyphenyControlConnector.stopPolypheny();
                }
            } finally {
                System.exit( 1 );
            }
        }
        return false;
    }
}
