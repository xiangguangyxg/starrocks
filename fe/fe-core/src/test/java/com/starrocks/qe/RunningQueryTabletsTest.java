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

import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.planner.CacheStatsScanNode;
import com.starrocks.planner.HdfsScanNode;
import com.starrocks.planner.MetaScanNode;
import com.starrocks.planner.OlapScanNode;
import com.starrocks.planner.ScanNode;
import com.starrocks.qe.scheduler.FeExecuteCoordinator;
import com.starrocks.qe.scheduler.dag.JobSpec;
import com.starrocks.qe.scheduler.slot.LogicalSlot;
import com.starrocks.rpc.ThriftConnectionPool;
import com.starrocks.rpc.ThriftRPCRequestExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.service.ExecuteEnv;
import com.starrocks.service.FrontendServiceImpl;
import com.starrocks.system.Frontend;
import com.starrocks.thrift.TGetTabletsReadByQueriesRequest;
import com.starrocks.thrift.TGetTabletsReadByQueriesResponse;
import com.starrocks.thrift.TInternalScanRange;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TQueryOptions;
import com.starrocks.thrift.TScanRange;
import com.starrocks.thrift.TScanRangeLocations;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TUniqueId;
import mockit.Mock;
import mockit.MockUp;
import org.apache.thrift.TApplicationException;
import org.apache.thrift.TException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class RunningQueryTabletsTest {
    private static final Set<Long> CANDIDATES = Set.of(1L, 2L, 3L);

    private final List<TUniqueId> registered = new ArrayList<>();
    private final Map<String, TGetTabletsReadByQueriesResponse> answers = new HashMap<>();
    private final List<String> asked = new ArrayList<>();

    @AfterEach
    public void tearDown() {
        registered.forEach(QeProcessorImpl.INSTANCE::unregisterQuery);
    }

    private void register(QeProcessorImpl.QueryInfo info) throws StarRocksException {
        TUniqueId id = new TUniqueId(3230, registered.size());
        QeProcessorImpl.INSTANCE.registerQuery(id, info);
        registered.add(id);
    }

    private static DefaultCoordinator coordinator(int timeoutSecond, ScanNode... scanNodes) {
        TQueryOptions options = new TQueryOptions();
        options.setQuery_timeout(timeoutSecond);
        JobSpec jobSpec = Mockito.mock(JobSpec.class);
        Mockito.when(jobSpec.getQueryOptions()).thenReturn(options);
        DefaultCoordinator coordinator = Mockito.mock(DefaultCoordinator.class);
        Mockito.when(coordinator.getJobSpec()).thenReturn(jobSpec);
        Mockito.when(coordinator.getScanNodes()).thenReturn(List.of(scanNodes));
        return coordinator;
    }

    private static ScanNode olapScan(long... tabletIds) {
        List<TScanRangeLocations> ranges = new ArrayList<>();
        for (long tabletId : tabletIds) {
            TInternalScanRange internal = new TInternalScanRange();
            internal.setTablet_id(tabletId);
            TScanRange range = new TScanRange();
            range.setInternal_scan_range(internal);
            ranges.add(new TScanRangeLocations().setScan_range(range));
        }
        return scan(OlapScanNode.class, ranges);
    }

    private static ScanNode scan(Class<? extends ScanNode> type, List<TScanRangeLocations> ranges) {
        ScanNode scanNode = Mockito.mock(type);
        Mockito.when(scanNode.getScanRangeLocations(Mockito.anyLong())).thenReturn(ranges);
        return scanNode;
    }

    private static Set<Long> local() {
        return QeProcessorImpl.INSTANCE.getTabletsReadByQueries(CANDIDATES);
    }

    @Test
    public void testLocalQueries() throws StarRocksException {
        Assertions.assertEquals(Set.of(), local());

        // Neither a query being planned nor one that runs in the FE has scan nodes.
        register(QeProcessorImpl.QueryInfo.fromPlanningQuery(new ConnectContext(), "select 1"));
        register(new QeProcessorImpl.QueryInfo(Mockito.mock(FeExecuteCoordinator.class)));

        ScanNode connectorScan = Mockito.mock(HdfsScanNode.class);
        register(new QeProcessorImpl.QueryInfo(coordinator(300, connectorScan, olapScan(1L, 9L))));
        Assertions.assertEquals(Set.of(1L), local());
        // Its scan ranges are produced incrementally, so asking for them would take them away from the query.
        Mockito.verify(connectorScan, Mockito.never()).getScanRangeLocations(Mockito.anyLong());

        // Every other scan node that reads tablets.
        List<TScanRangeLocations> internalRanges = olapScan(3L).getScanRangeLocations(0);
        for (ScanNode scanNode : List.of(scan(MetaScanNode.class, internalRanges),
                scan(CacheStatsScanNode.class, internalRanges))) {
            QeProcessorImpl.INSTANCE.unregisterQuery(registered.remove(registered.size() - 1));
            register(new QeProcessorImpl.QueryInfo(coordinator(300, scanNode)));
            Assertions.assertEquals(Set.of(3L), local(), scanNode.getClass().getSimpleName());
        }
    }

    @Test
    public void testQueryPastItsDeadlineDoesNotCount() throws StarRocksException {
        // Far enough in the past to outlast the queue pending timeout too.
        DefaultCoordinator expired = coordinator(-1_000_000, olapScan(1L));
        register(new QeProcessorImpl.QueryInfo(expired));
        Assertions.assertEquals(Set.of(), local());

        // The slot allows it to run longer than the current settings do.
        LogicalSlot slot = Mockito.mock(LogicalSlot.class);
        Mockito.when(slot.getExpiredAllocatedTimeMs()).thenReturn(System.currentTimeMillis() + 60_000L);
        Mockito.when(expired.getSlot()).thenReturn(slot);
        Assertions.assertEquals(Set.of(1L), local());
    }

    @Test
    public void testNegativePendingTimeoutDoesNotShortenTheDeadline() throws StarRocksException {
        int saved = GlobalVariable.getQueryQueuePendingTimeoutSecond();
        GlobalVariable.setQueryQueuePendingTimeoutSecond(-600);
        try {
            register(new QeProcessorImpl.QueryInfo(coordinator(300, olapScan(1L))));
            Assertions.assertEquals(Set.of(1L), local());
        } finally {
            GlobalVariable.setQueryQueuePendingTimeoutSecond(saved);
        }
    }

    @Test
    public void testServiceAnswersWithLocalQueries() throws Exception {
        register(new QeProcessorImpl.QueryInfo(coordinator(300, olapScan(1L, 9L))));
        TGetTabletsReadByQueriesRequest request = new TGetTabletsReadByQueriesRequest();
        request.setTablet_ids(List.of(1L, 2L));
        TGetTabletsReadByQueriesResponse response =
                new FrontendServiceImpl(ExecuteEnv.getInstance()).getTabletsReadByQueries(request);
        Assertions.assertEquals(TStatusCode.OK, response.getStatus().getStatus_code());
        Assertions.assertEquals(List.of(1L), response.getTablet_ids());
    }

    private static Frontend frontend(String host, boolean alive) {
        Frontend frontend = Mockito.mock(Frontend.class);
        Mockito.when(frontend.getHost()).thenReturn(host);
        Mockito.when(frontend.getRpcPort()).thenReturn(9020);
        Mockito.when(frontend.isAlive()).thenReturn(alive);
        return frontend;
    }

    private void mockCluster() {
        List<Frontend> frontends = List.of(frontend("self", true), frontend("dead", false),
                frontend("peer1", true), frontend("peer2", true));
        NodeMgr nodeMgr = Mockito.mock(NodeMgr.class);
        Mockito.when(nodeMgr.getSelfNode()).thenReturn(Pair.create("self", 9010));
        Mockito.when(nodeMgr.getFrontends(null)).thenReturn(frontends);
        new MockUp<GlobalStateMgr>() {
            @Mock
            public NodeMgr getNodeMgr() {
                return nodeMgr;
            }
        };
        new MockUp<ThriftRPCRequestExecutor>() {
            @Mock
            public <R, C extends org.apache.thrift.TServiceClient> R call(ThriftConnectionPool<C> pool,
                    TNetworkAddress address, int timeoutMs, ThriftRPCRequestExecutor.MethodCallable<C, R> callable)
                    throws TException {
                asked.add(address.getHostname());
                TGetTabletsReadByQueriesResponse answer = answers.get(address.getHostname());
                if (answer == null) {
                    throw new TApplicationException(TApplicationException.UNKNOWN_METHOD, "old version");
                }
                return (R) answer;
            }
        };
    }

    private static TGetTabletsReadByQueriesResponse answer(TStatusCode code, List<Long> tabletIds) {
        return new TGetTabletsReadByQueriesResponse().setStatus(new TStatus(code)).setTablet_ids(tabletIds);
    }

    @Test
    public void testAsksEveryAlivePeer() throws Exception {
        mockCluster();
        register(new QeProcessorImpl.QueryInfo(coordinator(300, olapScan(1L))));
        answers.put("peer1", answer(TStatusCode.OK, List.of()));
        answers.put("peer2", answer(TStatusCode.OK, List.of(3L)));
        Assertions.assertEquals(Set.of(1L, 3L), RunningQueryTablets.find(CANDIDATES));
        Assertions.assertEquals(List.of("peer1", "peer2"), asked);

        int saved = RunningQueryTablets.maxTabletsPerRequest;
        RunningQueryTablets.maxTabletsPerRequest = 2;
        try {
            asked.clear();
            Assertions.assertEquals(Set.of(1L, 3L), RunningQueryTablets.find(CANDIDATES));
            Assertions.assertEquals(List.of("peer1", "peer1", "peer2", "peer2"), asked);
        } finally {
            RunningQueryTablets.maxTabletsPerRequest = saved;
        }
    }

    @Test
    public void testInterruptStopsAsking() {
        mockCluster();
        answers.put("peer1", answer(TStatusCode.OK, List.of()));
        answers.put("peer2", answer(TStatusCode.OK, List.of()));
        Thread.currentThread().interrupt();
        try {
            Assertions.assertThrows(TException.class, () -> RunningQueryTablets.find(CANDIDATES));
        } finally {
            Assertions.assertTrue(Thread.interrupted());
        }
        Assertions.assertEquals(List.of(), asked);
    }

    @Test
    public void testAnyPeerWithoutAnAnswerFails() {
        mockCluster();
        answers.put("peer1", answer(TStatusCode.OK, List.of()));
        // An old version that does not know the RPC.
        Assertions.assertThrows(TException.class, () -> RunningQueryTablets.find(CANDIDATES));
        answers.put("peer2", answer(TStatusCode.INTERNAL_ERROR, List.of()));
        Assertions.assertThrows(TException.class, () -> RunningQueryTablets.find(CANDIDATES));
        answers.put("peer2", new TGetTabletsReadByQueriesResponse().setTablet_ids(List.of()));
        Assertions.assertThrows(TException.class, () -> RunningQueryTablets.find(CANDIDATES));
        answers.put("peer2", new TGetTabletsReadByQueriesResponse().setStatus(new TStatus(TStatusCode.OK)));
        Assertions.assertThrows(TException.class, () -> RunningQueryTablets.find(CANDIDATES));
    }
}
