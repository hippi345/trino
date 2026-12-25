/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.sql.planner.planprinter;

import com.google.common.collect.ImmutableList;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.operator.WindowInfo;
import io.trino.operator.WindowInfo.DriverWindowInfo;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;
import java.util.Map;

import static java.util.Objects.requireNonNull;

public class WindowPlanNodeStats
        extends PlanNodeStats
{
    private final WindowInfo windowInfo;

    public WindowPlanNodeStats(
            PlanNodeId planNodeId,
            Duration planNodeScheduledTime,
            Duration planNodeCpuTime,
            Duration planNodeBlockedTime,
            long planNodeInputPositions,
            DataSize planNodeInputDataSize,
            long planNodeOutputPositions,
            DataSize planNodeOutputDataSize,
            DataSize planNodeSpilledDataSize,
            Map<String, BasicOperatorStats> operatorStats,
            WindowInfo windowInfo)
    {
        super(planNodeId,
                planNodeScheduledTime,
                planNodeCpuTime,
                planNodeBlockedTime,
                planNodeInputPositions,
                planNodeInputDataSize,
                DataSize.ofBytes(0L),
                Duration.valueOf("0s"),
                planNodeOutputPositions,
                planNodeOutputDataSize,
                planNodeSpilledDataSize,
                operatorStats);
        this.windowInfo = requireNonNull(windowInfo, "windowInfo is null");
    }

    public WindowOperatorStats getWindowOperatorStats()
    {
        return WindowOperatorStats.create(windowInfo);
    }

    @Override
    public PlanNodeStats mergeWith(PlanNodeStats other)
    {
        return mergeWith(ImmutableList.of(other));
    }

    @Override
    public PlanNodeStats mergeWith(List<PlanNodeStats> others)
    {
        PlanNodeStats merged = super.mergeWith(others);

        ImmutableList.Builder<DriverWindowInfo> driverWindowInfos = ImmutableList.builder();
        driverWindowInfos.addAll(windowInfo.getWindowInfos());
        for (PlanNodeStats other : others) {
            if (other instanceof WindowPlanNodeStats windowOther) {
                driverWindowInfos.addAll(windowOther.windowInfo.getWindowInfos());
            }
        }

        return new WindowPlanNodeStats(
                merged.getPlanNodeId(),
                merged.getPlanNodeScheduledTime(),
                merged.getPlanNodeCpuTime(),
                merged.getPlanNodeBlockedTime(),
                merged.getPlanNodeInputPositions(),
                merged.getPlanNodeInputDataSize(),
                merged.getPlanNodeOutputPositions(),
                merged.getPlanNodeOutputDataSize(),
                merged.getPlanNodeSpilledDataSize(),
                merged.operatorStats,
                new WindowInfo(driverWindowInfos.build()));
    }
}
