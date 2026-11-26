/*
 * The MIT License (MIT)
 *
 * Copyright (c) 2019-2026 The Polypheny Project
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
 *
 */

package org.polypheny.simpleclient.scenario.vectorbench;

import java.util.Map;
import java.util.Random;
import lombok.extern.slf4j.Slf4j;
import org.polypheny.simpleclient.scenario.AbstractConfig;


@Slf4j
public class VectorBenchConfig extends AbstractConfig {

    public String mode;

    public String dataStoreFeature;
    public String dataStoreMetadata;

    public String postgresHost;

    public long randomSeedInsert;
    public long randomSeedQuery;

    public int dimensionFeatureVectors;
    public int batchSizeInserts;
    public int batchSizeQueries;

    public int numberOfEntries;
    public int numberOfSimpleKnnIntFeatureQueries;
    public int numberOfSimpleKnnRealFeatureQueries;
    public int numberOfSimpleMetadataQueries;
    public int numberOfSimpleKnnIdIntFeatureQueries;
    public int numberOfSimpleKnnIdRealFeatureQueries;
    public int numberOfMetadataKnnIntFeatureQueries;
    public int numberOfMetadataKnnRealFeatureQueries;
    public int numberOfSimpleKnnRealCrossJoinQueries;
    public int numberOfMetadataKnnRealCrossJoinQueries;
    public int numberOfSimpleKnnRealFeatureFilteredQueries;
    public int numberOfSimpleKnnBooleanFeatureQueries;
    public int numberOfSimpleKnnBooleanFeatureFilteredQueries;

//    public final int numberOfCombinedQueries;

    public int limitKnnQueries;
    public String distanceNorm;
    public String booleanDistanceNorm;

    public boolean useIndex;
    public String indexMethod;
    public int indexM;
    public int indexEfConstruction;
    public int indexLists;

    // Query-time index parameters (pgvector, applied on the direct-postgres path only)
    public int queryEfSearch;
    public int queryProbes;

    public int numberOfRecallQueries;
    public boolean supportsNotNullArray;


    public VectorBenchConfig( Map<String, String> cdl, String system, int multiplier ) {
        super( "vectorBench", system, cdl );

        mode = cdlGetOrDefault( cdl, "mode", "polypheny" );
        dataStoreFeature = cdl.get( "dataStoreFeature" );
        dataStoreMetadata = cdl.get( "dataStoreMetadata" );

        supportsNotNullArray = cdl.get( "supportsNotNullArray" ) == null || Boolean.parseBoolean( cdl.get( "supportsNotNullArray" ) );

        // Assume hsqldb is already added before as a default, we have to remove it here, otherwise Scenario#findMatchingDataStoreName(...) throws
        // when called from VectorBench#resolveStores(...).
        dataStores.clear();
        dataStores.add( dataStoreFeature );
        if ( !dataStoreFeature.equals( dataStoreMetadata ) ) {
            dataStores.add( dataStoreMetadata );
        }

        if ( Boolean.parseBoolean( cdl.get( "useRandomSeeds" ) ) ) {
            Random tempRand = new Random();
            randomSeedInsert = tempRand.nextLong();
            randomSeedQuery = tempRand.nextLong();
        } else {
            randomSeedInsert = Long.parseLong( cdl.get( "randomSeedInsert" ) );
            randomSeedQuery = Long.parseLong( cdl.get( "randomSeedQuery" ) );
        }

        dimensionFeatureVectors = Integer.parseInt( cdl.get( "dimensionFeatureVectors" ) );
        batchSizeInserts = Integer.parseInt( cdl.get( "batchSizeInserts" ) );
        numberOfEntries = Integer.parseInt( cdl.get( "numberOfEntries" ) ) * multiplier;

        batchSizeQueries = Integer.parseInt( cdl.get( "batchSizeQueries" ) );
        numberOfSimpleKnnIntFeatureQueries = Integer.parseInt( cdl.get( "numberOfSimpleKnnIntFeatureQueries" ) ) * multiplier;
        numberOfSimpleKnnRealFeatureQueries = Integer.parseInt( cdl.get( "numberOfSimpleKnnRealFeatureQueries" ) ) * multiplier;
        numberOfSimpleMetadataQueries = Integer.parseInt( cdl.get( "numberOfSimpleMetadataQueries" ) ) * multiplier;
        numberOfSimpleKnnIdIntFeatureQueries = Integer.parseInt( cdl.get( "numberOfSimpleKnnIdIntFeatureQueries" ) ) * multiplier;
        numberOfSimpleKnnIdRealFeatureQueries = Integer.parseInt( cdl.get( "numberOfSimpleKnnIdRealFeatureQueries" ) ) * multiplier;
        numberOfMetadataKnnIntFeatureQueries = Integer.parseInt( cdl.get( "numberOfMetadataKnnIntFeatureQueries" ) ) * multiplier;
        numberOfMetadataKnnRealFeatureQueries = Integer.parseInt( cdl.get( "numberOfMetadataKnnRealFeatureQueries" ) ) * multiplier;
        numberOfSimpleKnnRealCrossJoinQueries = Integer.parseInt( cdl.get( "numberOfSimpleKnnRealCrossJoinQueries" ) ) * multiplier;
        numberOfMetadataKnnRealCrossJoinQueries = Integer.parseInt( cdl.get( "numberOfMetadataKnnRealCrossJoinQueries" ) ) * multiplier;
        numberOfSimpleKnnRealFeatureFilteredQueries = Integer.parseInt( cdl.get( "numberOfSimpleKnnRealFeatureFilteredQueries") ) * multiplier;
        numberOfSimpleKnnBooleanFeatureQueries = Integer.parseInt( cdl.get( "numberOfSimpleKnnBooleanFeatureQueries" ) ) * multiplier;
        numberOfSimpleKnnBooleanFeatureFilteredQueries = Integer.parseInt( cdl.get( "numberOfSimpleKnnBooleanFeatureFilteredQueries" ) ) * multiplier;
        //TODO: insert missing
//        numberOfCombinedQueries = getIntProperty( properties, "numberOfCombinedQueries" ) * multiplier;
        limitKnnQueries = Integer.parseInt( cdl.get( "limitKnnQueries" ) );
        distanceNorm = cdl.get( "distanceNorm" ).trim();
        booleanDistanceNorm = cdl.get( "booleanDistanceNorm" ).trim();
        postgresHost = cdlGetOrDefault( cdl, "postgresHost", "127.0.0.1" );

        useIndex = Boolean.parseBoolean( cdlGetOrDefault( cdl, "useIndex", "false" ) );
        indexMethod = cdlGetOrDefault( cdl, "indexMethod", "hnsw" );
        indexM = Integer.parseInt( cdlGetOrDefault( cdl, "indexM", "16" ) );
        indexEfConstruction = Integer.parseInt( cdlGetOrDefault( cdl, "indexEfConstruction", "64" ) );
        indexLists = Integer.parseInt( cdlGetOrDefault( cdl, "indexLists", "100" ) );
        queryEfSearch = Integer.parseInt( cdlGetOrDefault( cdl, "queryEfSearch", "40" ) );
        queryProbes = Integer.parseInt( cdlGetOrDefault( cdl, "queryProbes", "1" ) );

        numberOfRecallQueries = Integer.parseInt( cdlGetOrDefault( cdl, "numberOfRecallQueries", "100" ) );
    }


    public VectorBenchConfig( Map<String, String> cdl ) {
        this( cdl, cdl.get( "store" ), 1 );
    }


    // For MultiBench
    protected VectorBenchConfig(String scenario, String system, Map<String, String> cdl ) {
        super( scenario, system, cdl );
    }


    @Override
    public boolean usePreparedBatchForDataInsertion() {
        return true;
    }

}
