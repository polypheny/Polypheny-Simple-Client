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
import java.io.IOException;
import java.util.Properties;

/** A single benchmark execution with its own configuration and resources. */
public interface BenchmarkRun extends AutoCloseable {

    @FunctionalInterface
    interface Phases {
        Properties execute() throws Exception;
    }

    default Properties run( int jobId, Phases phases ) throws Exception {
        return phases.execute();
    }

    default void copyResults( File output ) throws IOException {
    }

    /** Returns whether the agent should stop after this cancellation. */
    default boolean abort( boolean singleJob ) {
        return false;
    }

    default boolean wasAborted() {
        return false;
    }

    void prepare() throws Exception;

    void warmUp( Properties results ) throws Exception;

    void execute( Properties results ) throws Exception;

    void analyze( Properties results ) throws Exception;

    default boolean requiresCompleteLifecycle() {
        return false;
    }

    @Override
    void close() throws Exception;
}
