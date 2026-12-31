// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.qe;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Lists;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.rpc.ThriftConnectionPool;
import com.starrocks.rpc.ThriftRPCRequestExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.system.Frontend;
import com.starrocks.thrift.TGetTabletsReadByQueriesRequest;
import com.starrocks.thrift.TGetTabletsReadByQueriesResponse;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TStatusCode;
import org.apache.thrift.TException;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Finds the tablets that running queries read, across all FEs.
 */
public final class RunningQueryTablets {

    // Keeps a request far below the size limit of a Thrift message, however many tablets wait to be dropped.
    @VisibleForTesting
    static int maxTabletsPerRequest = 100_000;

    private RunningQueryTablets() {
    }

    /**
     * Returns those of {@code tabletIds} that a query running on any alive FE reads.
     *
     * @throws TException if an alive FE does not answer, for example because it does not know the RPC yet during a
     *         rolling upgrade. Its queries are then unknown, so the caller must treat every tablet as being read.
     */
    public static Set<Long> find(Set<Long> tabletIds) throws TException {
        Set<Long> result = QeProcessorImpl.INSTANCE.getTabletsReadByQueries(tabletIds);
        NodeMgr nodeMgr = GlobalStateMgr.getCurrentState().getNodeMgr();
        Pair<String, Integer> self = nodeMgr.getSelfNode();
        List<List<Long>> batches = Lists.partition(new ArrayList<>(tabletIds), maxTabletsPerRequest);
        for (Frontend frontend : nodeMgr.getFrontends(null)) {
            if (!frontend.isAlive() || frontend.getHost().equals(self.first)) {
                continue;
            }
            TNetworkAddress address = new TNetworkAddress(frontend.getHost(), frontend.getRpcPort());
            for (List<Long> batch : batches) {
                // The calling daemon is interrupted when this node loses its leadership.
                if (Thread.currentThread().isInterrupted()) {
                    throw new TException("interrupted");
                }
                TGetTabletsReadByQueriesRequest request = new TGetTabletsReadByQueriesRequest();
                request.setTablet_ids(batch);
                TGetTabletsReadByQueriesResponse response = ThriftRPCRequestExecutor.call(
                        ThriftConnectionPool.frontendPool, address, Config.thrift_rpc_timeout_ms,
                        client -> client.getTabletsReadByQueries(request));
                if (!response.isSetStatus() || response.getStatus().getStatus_code() != TStatusCode.OK
                        || !response.isSetTablet_ids()) {
                    throw new TException("unexpected response from FE " + frontend.getHost() + ": " + response);
                }
                result.addAll(response.getTablet_ids());
            }
        }
        return result;
    }
}
