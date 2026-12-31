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

package com.starrocks.catalog;

import com.starrocks.common.Config;
import com.starrocks.planner.PlanFragment;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.QeProcessorImpl;
import com.starrocks.qe.RunningQueryTablets;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.apache.thrift.TException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Verifies that {@link CatalogRecycleBin#eraseMaterializedIndex} keeps a generation replaced by a tablet split or merge
 * while a query planned on it is still running.
 */
public class CatalogRecycleBinRunningQueryTest {
    private static final TUniqueId QUERY_ID = new TUniqueId(3230, 1);
    private static final String DB_NAME = "recycle_bin_running_query_db";

    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;
    private static long dbId;
    private static int tableCounter = 0;

    private final CatalogRecycleBin bin = new CatalogRecycleBin();

    @BeforeAll
    public static void beforeAll() throws Exception {
        UtFrameUtils.createMinStarRocksCluster(RunMode.SHARED_DATA);
        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withDatabase(DB_NAME).useDatabase(DB_NAME);
        dbId = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME).getId();
    }

    @AfterEach
    public void unregisterQuery() {
        QeProcessorImpl.INSTANCE.unregisterQuery(QUERY_ID);
    }

    /** Parks the base index of {@code partition}, as a reshard that replaced it does. */
    private RecycleMaterializedIndexInfo park(OlapTable table, String partition) {
        PhysicalPartition physical = table.getPartition(partition).getSubPartitions().iterator().next();
        RecycleMaterializedIndexInfo info = new RecycleMaterializedIndexInfo(dbId, table.getId(), physical.getId(),
                physical.getLatestBaseIndex().getId());
        bin.recycleMaterializedIndex(info);
        return info;
    }

    private OlapTable createTable() throws Exception {
        String name = "t_" + tableCounter++;
        starRocksAssert.withTable("CREATE TABLE " + name + " (k bigint NOT NULL, dt date NOT NULL, v bigint)\n"
                + "DUPLICATE KEY(k, dt)\n"
                + "PARTITION BY RANGE(dt) (\n"
                + "    PARTITION p1 VALUES LESS THAN ('2024-02-01'),\n"
                + "    PARTITION p2 VALUES LESS THAN ('2024-03-01'))\n"
                + "DISTRIBUTED BY HASH(k) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1')");
        return (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(DB_NAME, name);
    }

    private static void startQuery(OlapTable table) throws Exception {
        String sql = "select * from " + table.getName() + " partition(p1)";
        ExecPlan plan = UtFrameUtils.getPlanAndFragment(connectContext, sql).second;
        List<PlanFragment> fragments = plan.getFragments();
        DefaultCoordinator coordinator = new DefaultCoordinator.Factory().createQueryScheduler(connectContext, fragments,
                plan.getScanNodes(), plan.getDescTbl().toThrift(), plan);
        QeProcessorImpl.INSTANCE.registerQuery(QUERY_ID, new QeProcessorImpl.QueryInfo(coordinator));
    }

    private void eraseAfterRetention() {
        bin.eraseMaterializedIndex(
                System.currentTimeMillis() + Config.partition_recycle_retention_period_secs * 1000L + 1000L);
    }

    @Test
    public void testKeptWhileAQueryReadsIt() throws Exception {
        OlapTable table = createTable();
        startQuery(table);
        RecycleMaterializedIndexInfo info = park(table, "p1");

        eraseAfterRetention();
        Assertions.assertTrue(bin.isMaterializedIndexRecycled(info.getIndexId()));
        Assertions.assertFalse(info.getTabletIds().isEmpty(), "the tablets stay in the catalog, which keeps their shards");

        QeProcessorImpl.INSTANCE.unregisterQuery(QUERY_ID);
        eraseAfterRetention();
        Assertions.assertFalse(bin.isMaterializedIndexRecycled(info.getIndexId()));
        Assertions.assertTrue(info.getTabletIds().isEmpty());
    }

    @Test
    public void testQueryOnAnotherPartitionDoesNotHoldIt() throws Exception {
        OlapTable table = createTable();
        startQuery(table);
        // The index has the same id as that of p1.
        RecycleMaterializedIndexInfo info = park(table, "p2");
        eraseAfterRetention();
        Assertions.assertFalse(bin.isMaterializedIndexRecycled(info.getIndexId()));
    }

    @Test
    public void testHeldGenerationsDoNotUseUpTheBudget() throws Exception {
        OlapTable read = createTable();
        OlapTable unread = createTable();
        startQuery(read);
        RecycleMaterializedIndexInfo held = park(read, "p1");
        RecycleMaterializedIndexInfo free1 = park(unread, "p1");
        OlapTable unread2 = createTable();
        RecycleMaterializedIndexInfo free2 = park(unread2, "p1");

        int saved = Config.catalog_recycle_bin_erase_max_operations_per_cycle;
        Config.catalog_recycle_bin_erase_max_operations_per_cycle = 1;
        try {
            eraseAfterRetention();
            Assertions.assertTrue(bin.isMaterializedIndexRecycled(free1.getIndexId())
                    ^ bin.isMaterializedIndexRecycled(free2.getIndexId()), "one is erased in a cycle");
            eraseAfterRetention();
            Assertions.assertFalse(bin.isMaterializedIndexRecycled(free1.getIndexId()));
            Assertions.assertFalse(bin.isMaterializedIndexRecycled(free2.getIndexId()));
            Assertions.assertTrue(bin.isMaterializedIndexRecycled(held.getIndexId()));
        } finally {
            Config.catalog_recycle_bin_erase_max_operations_per_cycle = saved;
        }
    }

    @Test
    public void testKeptWhenAnFeDoesNotAnswer() throws Exception {
        RecycleMaterializedIndexInfo info = park(createTable(), "p1");
        AtomicBoolean reachable = new AtomicBoolean(false);
        new MockUp<RunningQueryTablets>() {
            @Mock
            public Set<Long> find(Set<Long> tabletIds) throws TException {
                if (!reachable.get()) {
                    throw new TException("timeout");
                }
                return Set.of();
            }
        };
        eraseAfterRetention();
        Assertions.assertTrue(bin.isMaterializedIndexRecycled(info.getIndexId()));
        reachable.set(true);
        eraseAfterRetention();
        Assertions.assertFalse(bin.isMaterializedIndexRecycled(info.getIndexId()));
    }

    @Test
    public void testNothingIsErasedAfterLeadershipIsLost() throws Exception {
        RecycleMaterializedIndexInfo info = park(createTable(), "p1");
        // A running daemon whose captured lease is not valid.
        new MockUp<CatalogRecycleBin>() {
            @Mock
            public boolean isRunning() {
                return true;
            }
        };
        eraseAfterRetention();
        Assertions.assertTrue(bin.isMaterializedIndexRecycled(info.getIndexId()));
        Assertions.assertFalse(info.getTabletIds().isEmpty());
    }
}
