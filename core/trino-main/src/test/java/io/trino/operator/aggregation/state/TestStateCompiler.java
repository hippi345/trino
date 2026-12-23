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
package io.trino.operator.aggregation.state;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceOutput;
import io.airlift.slice.Slices;
import io.trino.array.BooleanBigArray;
import io.trino.array.DoubleBigArray;
import io.trino.array.LongBigArray;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.aggregation.state.FlatAggregationStateLayout.StatePlacement;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.BlockBuilderStatus;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.Int128ArrayBlockBuilder;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.SqlRow;
import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.AccumulatorStateFactory;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.function.GroupedAccumulatorState;
import io.trino.spi.function.InOut;
import io.trino.spi.function.InternalDataAccessor;
import io.trino.spi.type.AbstractType;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.UuidType;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createBooleansBlock;
import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.FixedSizeRecords.MAX_SLAB_BYTES;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.UuidType.javaUuidToTrinoUuid;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.util.StructuralTestUtil.mapType;
import static io.trino.util.StructuralTestUtil.sqlMapOf;
import static io.trino.util.StructuralTestUtil.sqlRowOf;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestStateCompiler
{
    @Test
    public void testPrimitiveNullableLongSerialization()
    {
        AccumulatorStateFactory<NullableLongState> factory = StateCompiler.generateStateFactory(NullableLongState.class);
        AccumulatorStateSerializer<NullableLongState> serializer = StateCompiler.generateStateSerializer(NullableLongState.class);
        NullableLongState state = factory.createSingleState();
        NullableLongState deserializedState = factory.createSingleState();

        state.setValue(2);
        state.setNull(false);

        BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(2);
        serializer.serialize(state, builder);
        state.setNull(true);
        serializer.serialize(state, builder);

        Block block = builder.build();

        assertThat(block.isNull(0)).isFalse();
        assertThat(BIGINT.getLong(block, 0)).isEqualTo(state.getValue());
        serializer.deserialize(block, 0, deserializedState);
        assertThat(deserializedState.getValue()).isEqualTo(state.getValue());

        assertThat(block.isNull(1)).isTrue();
    }

    @Test
    public void testPrimitiveLongSerialization()
    {
        AccumulatorStateFactory<LongState> factory = StateCompiler.generateStateFactory(LongState.class);
        AccumulatorStateSerializer<LongState> serializer = StateCompiler.generateStateSerializer(LongState.class);
        LongState state = factory.createSingleState();
        LongState deserializedState = factory.createSingleState();

        state.setValue(2);

        BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(1);
        serializer.serialize(state, builder);

        Block block = builder.build();

        assertThat(BIGINT.getLong(block, 0)).isEqualTo(state.getValue());
        serializer.deserialize(block, 0, deserializedState);
        assertThat(deserializedState.getValue()).isEqualTo(state.getValue());
    }

    @Test
    public void testGetSerializedType()
    {
        AccumulatorStateSerializer<LongState> serializer = StateCompiler.generateStateSerializer(LongState.class);
        assertThat(serializer.getSerializedType()).isEqualTo(BIGINT);
    }

    @Test
    public void testPrimitiveBooleanSerialization()
    {
        AccumulatorStateFactory<BooleanState> factory = StateCompiler.generateStateFactory(BooleanState.class);
        AccumulatorStateSerializer<BooleanState> serializer = StateCompiler.generateStateSerializer(BooleanState.class);
        BooleanState state = factory.createSingleState();
        BooleanState deserializedState = factory.createSingleState();

        state.setBoolean(true);

        BlockBuilder builder = BOOLEAN.createFixedSizeBlockBuilder(1);
        serializer.serialize(state, builder);

        Block block = builder.build();
        serializer.deserialize(block, 0, deserializedState);
        assertThat(deserializedState.isBoolean()).isEqualTo(state.isBoolean());
    }

    @Test
    public void testPrimitiveByteSerialization()
    {
        AccumulatorStateFactory<ByteState> factory = StateCompiler.generateStateFactory(ByteState.class);
        AccumulatorStateSerializer<ByteState> serializer = StateCompiler.generateStateSerializer(ByteState.class);
        ByteState state = factory.createSingleState();
        ByteState deserializedState = factory.createSingleState();

        state.setByte((byte) 3);

        BlockBuilder builder = TINYINT.createFixedSizeBlockBuilder(1);
        serializer.serialize(state, builder);

        Block block = builder.build();
        serializer.deserialize(block, 0, deserializedState);
        assertThat(deserializedState.getByte()).isEqualTo(state.getByte());
    }

    @Test
    public void testNonPrimitiveSerialization()
    {
        AccumulatorStateFactory<SliceState> factory = StateCompiler.generateStateFactory(SliceState.class);
        AccumulatorStateSerializer<SliceState> serializer = StateCompiler.generateStateSerializer(SliceState.class);
        SliceState state = factory.createSingleState();
        SliceState deserializedState = factory.createSingleState();

        state.setSlice(null);
        BlockBuilder nullBlockBuilder = VARCHAR.createBlockBuilder(null, 1);
        serializer.serialize(state, nullBlockBuilder);
        Block nullBlock = nullBlockBuilder.build();
        serializer.deserialize(nullBlock, 0, deserializedState);
        assertThat(deserializedState.getSlice()).isEqualTo(state.getSlice());

        state.setSlice(utf8Slice("test"));
        BlockBuilder builder = VARCHAR.createBlockBuilder(null, 1);
        serializer.serialize(state, builder);
        Block block = builder.build();
        serializer.deserialize(block, 0, deserializedState);
        assertThat(deserializedState.getSlice()).isEqualTo(state.getSlice());
    }

    @Test
    public void testVarianceStateSerialization()
    {
        AccumulatorStateFactory<VarianceState> factory = StateCompiler.generateStateFactory(VarianceState.class);
        AccumulatorStateSerializer<VarianceState> serializer = StateCompiler.generateStateSerializer(VarianceState.class);
        VarianceState singleState = factory.createSingleState();
        VarianceState deserializedState = factory.createSingleState();

        singleState.setMean(1);
        singleState.setCount(2);
        singleState.setM2(3);

        BlockBuilder builder = RowType.anonymous(ImmutableList.of(BIGINT, DOUBLE, DOUBLE)).createBlockBuilder(null, 1);
        serializer.serialize(singleState, builder);

        Block block = builder.build();
        serializer.deserialize(block, 0, deserializedState);

        assertThat(deserializedState.getCount()).isEqualTo(singleState.getCount());
        assertThat(deserializedState.getMean()).isEqualTo(singleState.getMean());
        assertThat(deserializedState.getM2()).isEqualTo(singleState.getM2());
    }

    @Test
    public void testComplexSerialization()
    {
        Type arrayType = new ArrayType(BIGINT);
        Type mapType = mapType(BIGINT, VARCHAR);
        Type rowType = RowType.anonymousRow(VARCHAR, BIGINT, VARCHAR);
        Map<String, Type> fieldMap = ImmutableMap.of("Block", arrayType, "SqlMap", mapType, "SqlRow", rowType);
        AccumulatorStateFactory<TestComplexState> factory = StateCompiler.generateStateFactory(TestComplexState.class, fieldMap);
        AccumulatorStateSerializer<TestComplexState> serializer = StateCompiler.generateStateSerializer(TestComplexState.class, fieldMap);
        TestComplexState singleState = factory.createSingleState();
        TestComplexState deserializedState = factory.createSingleState();

        singleState.setBoolean(true);
        singleState.setLong(1);
        singleState.setDouble(2.0);
        singleState.setByte((byte) 3);
        singleState.setInt(4);
        singleState.setSlice(utf8Slice("test"));
        singleState.setAnotherSlice(toSlice(1.0, 2.0, 3.0));
        singleState.setYetAnotherSlice(null);
        Block array = createLongsBlock(45);
        singleState.setBlock(array);
        singleState.setSqlMap(sqlMapOf(BIGINT, VARCHAR, ImmutableMap.of(123L, "testBlock")));
        singleState.setSqlRow(sqlRowOf(RowType.anonymousRow(VARCHAR, BIGINT, VARCHAR), "a", 777, "b"));

        BlockBuilder builder = serializer.getSerializedType().createBlockBuilder(null, 1);
        serializer.serialize(singleState, builder);

        Block block = builder.build();
        serializer.deserialize(block, 0, deserializedState);

        assertThat(deserializedState.getBoolean()).isEqualTo(singleState.getBoolean());
        assertThat(deserializedState.getLong()).isEqualTo(singleState.getLong());
        assertThat(deserializedState.getDouble()).isEqualTo(singleState.getDouble());
        assertThat(deserializedState.getByte()).isEqualTo(singleState.getByte());
        assertThat(deserializedState.getInt()).isEqualTo(singleState.getInt());
        assertThat(deserializedState.getSlice()).isEqualTo(singleState.getSlice());
        assertThat(deserializedState.getAnotherSlice()).isEqualTo(singleState.getAnotherSlice());
        assertThat(deserializedState.getYetAnotherSlice()).isEqualTo(singleState.getYetAnotherSlice());
        assertThat(BIGINT.getLong(deserializedState.getBlock(), 0)).isEqualTo(BIGINT.getLong(singleState.getBlock(), 0));

        SqlMap deserializedMap = deserializedState.getSqlMap();
        SqlMap expectedMap = singleState.getSqlMap();
        assertThat(BIGINT.getLong(deserializedMap.getRawKeyBlock(), deserializedMap.getRawOffset())).isEqualTo(BIGINT.getLong(expectedMap.getRawKeyBlock(), expectedMap.getRawOffset()));
        assertThat(VARCHAR.getSlice(deserializedMap.getRawValueBlock(), deserializedMap.getRawOffset())).isEqualTo(VARCHAR.getSlice(expectedMap.getRawValueBlock(), expectedMap.getRawOffset()));

        SqlRow sqlRow = deserializedState.getSqlRow();
        SqlRow expectedSqlRow = singleState.getSqlRow();
        assertThat(VARCHAR.getSlice(sqlRow.getRawFieldBlock(0), sqlRow.getRawIndex())).isEqualTo(VARCHAR.getSlice(expectedSqlRow.getRawFieldBlock(0), expectedSqlRow.getRawIndex()));
        assertThat(BIGINT.getLong(sqlRow.getRawFieldBlock(1), sqlRow.getRawIndex())).isEqualTo(BIGINT.getLong(expectedSqlRow.getRawFieldBlock(1), expectedSqlRow.getRawIndex()));
        assertThat(VARCHAR.getSlice(sqlRow.getRawFieldBlock(2), sqlRow.getRawIndex())).isEqualTo(VARCHAR.getSlice(expectedSqlRow.getRawFieldBlock(2), expectedSqlRow.getRawIndex()));
    }

    @Test
    public void testCompactableGroupedStateSelection()
    {
        assertThat(StateCompiler.generateInOutStateFactory(BIGINT).createGroupedState())
                .isNotInstanceOf(CompactableGroupedState.class);
        assertThat(StateCompiler.generateInOutStateFactory(VARCHAR).createGroupedState())
                .isInstanceOf(CompactableGroupedState.class);
        assertThat(StateCompiler.generateInOutStateFactory(new ArrayType(BIGINT)).createGroupedState())
                .isInstanceOf(CompactableGroupedState.class);
        assertThat(StateCompiler.generateStateFactory(TestSimpleState.class).createGroupedState())
                .isNotInstanceOf(CompactableGroupedState.class);
    }

    @Test
    public void testCompactGroupedStateWithMultipleFields()
    {
        Map<String, Type> fieldTypes = ImmutableMap.of(
                "Block", new ArrayType(BIGINT),
                "SqlMap", mapType(BIGINT, VARCHAR),
                "SqlRow", RowType.anonymousRow(VARCHAR, BIGINT, VARCHAR));
        TestComplexState state = StateCompiler.generateStateFactory(TestComplexState.class, fieldTypes).createGroupedState();
        CompactableGroupedState grouped = (CompactableGroupedState) state;
        grouped.ensureCapacity(2);
        for (int group = 0; group < 2; group++) {
            grouped.setGroupId(group);
            state.setSlice(Slices.allocate(3 * 1024 * 1024).slice(0, 10));
            state.setAnotherSlice(Slices.allocate(3 * 1024 * 1024).slice(0, 20));
            state.setLong(group);
        }

        grouped.setGroupId(0);
        long[] values = new long[1 << 20];
        values[1] = 7;
        state.setBlock(new LongArrayBlock(2, Optional.empty(), values).getRegion(1, 1));
        grouped.setGroupId(1);
        state.setBlock(null);

        LocalMemoryContext memory = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
        grouped.compactIfNecessary(memory);
        assertThat(memory.getBytes()).isZero();
        memory.close();

        grouped.setGroupId(0);
        assertThat(state.getSlice().byteArray()).hasSize(10);
        assertThat(state.getAnotherSlice().byteArray()).hasSize(20);
        assertThat(state.getYetAnotherSlice()).isNull();
        assertThat(state.getBlock().getRetainedSizeInBytes()).isLessThan(1024);
        assertThat(BIGINT.getLong(state.getBlock(), 0)).isEqualTo(7);
        grouped.setGroupId(1);
        assertThat(state.getLong()).isEqualTo(1);
    }

    @Test
    public void testEstimatedInOutStatesInstanceSizes()
    {
        AccumulatorStateFactory<InOut> factory = StateCompiler.generateInOutStateFactory(BIGINT);
        InOut groupedState = factory.createGroupedState();
        InOut singleState = factory.createSingleState();

        long expectedGroupedSize =
                instanceSize(groupedState.getClass()) +
                        new LongBigArray().sizeOf() + // values, 1024 longs
                        new BooleanBigArray().sizeOf(); // isNull, 1024 booleans

        assertThat(groupedState.getEstimatedSize())
                .isEqualTo(expectedGroupedSize)
                .isEqualTo(17568);

        assertThat(singleState.getEstimatedSize())
                .isEqualTo(instanceSize(singleState.getClass()))
                .isEqualTo(24);
    }

    @Test
    public void testEstimatedStateInstanceSizes()
    {
        AccumulatorStateFactory<TestSimpleState> stateFactory = StateCompiler.generateStateFactory(TestSimpleState.class);
        TestSimpleState groupedState = stateFactory.createGroupedState();
        TestSimpleState singleState = stateFactory.createSingleState();

        long expectedGroupedSize = instanceSize(groupedState.getClass()) +
                new LongBigArray().sizeOf() +
                new DoubleBigArray().sizeOf();

        assertThat(groupedState.getEstimatedSize())
                .isEqualTo(expectedGroupedSize)
                .isEqualTo(24744);

        assertThat(singleState.getEstimatedSize())
                .isEqualTo(instanceSize(singleState.getClass()))
                .isEqualTo(32);
    }

    @Test
    public void testFlatState()
    {
        AccumulatorStateFactory<TestFlatState> factory = StateCompiler.generateStateFactory(TestFlatState.class);
        assertThat(factory).isInstanceOf(FlatStateFactory.class);
        FlatStateFactory<?> flatFactory = (FlatStateFactory<?>) factory;
        // long and double in the wide part; int, byte, and boolean in the narrow part; the rarely
        // non-zero long outside the row
        assertThat(flatFactory.wideWidth()).isEqualTo(16);
        assertThat(flatFactory.narrowWidth()).isEqualTo(6);

        // two placements of the same state in one row must not overlap
        FlatAggregationStateLayout layout = FlatAggregationStateLayout.create(ImmutableList.of(flatFactory, flatFactory)).orElseThrow();
        assertThat(layout.rowSize()).isEqualTo(44);
        FlatStateRows rows = layout.createRows();
        List<TestFlatState> flatStates = layout.createStates(rows).stream()
                .map(TestFlatState.class::cast)
                .collect(toImmutableList());
        List<MethodHandle> viewConstructors = layout.placements().stream()
                .map(StatePlacement::generateViewConstructor)
                .collect(toImmutableList());
        List<TestFlatState> bigArrayStates = ImmutableList.of(factory.createGroupedState(), factory.createGroupedState());

        // cross the first slab's growth steps and two slab boundaries, growing as groups appear
        int groupCount = 2 * (rows.records().mask() + 1) + 7;
        for (int groupId = 0; groupId < groupCount; groupId++) {
            for (int state = 0; state < 2; state++) {
                for (TestFlatState groupedState : ImmutableList.of(flatStates.get(state), bigArrayStates.get(state))) {
                    GroupedAccumulatorState grouped = (GroupedAccumulatorState) groupedState;
                    grouped.ensureCapacity(groupId + 1);
                    TestFlatState written = groupedState;
                    // every other group's flat row is written through a view, created while the
                    // flat state is still on another group
                    if (groupedState == flatStates.get(state) && groupId % 2 == 1) {
                        written = (TestFlatState) view(viewConstructors.get(state), rows, groupId, grouped);
                    }
                    else {
                        grouped.setGroupId(groupId);
                    }
                    if (groupId % 3 != state) {
                        written.setLong(groupId * 3L + state);
                        written.setDouble(groupId / 2.0 - state);
                        written.setFlag(groupId % 2 == state);
                        written.setByte((byte) (groupId + state));
                        written.setInt(-groupId - state);
                        // only the first state sets the rarely non-zero field, once some groups
                        // exist, in a group written directly and in one written through a view,
                        // and every other time sets it back to zero
                        if (state == 0 && (groupId % 1000 == 500 || groupId % 1000 == 501)) {
                            written.setRare(groupId);
                            if (groupId % 2000 >= 1500) {
                                written.setRare(0);
                            }
                        }
                        else {
                            written.setRare(0);
                        }
                    }
                }
            }
        }

        for (int groupId = 0; groupId < groupCount; groupId++) {
            for (int state = 0; state < 2; state++) {
                TestFlatState flatState = flatStates.get(state);
                TestFlatState bigArrayState = bigArrayStates.get(state);
                ((GroupedAccumulatorState) bigArrayState).setGroupId(groupId);
                // the view is created and read while the flat state is still on another group
                TestFlatState view = (TestFlatState) view(viewConstructors.get(state), rows, groupId, (GroupedAccumulatorState) flatState);
                assertThat(view.getLong()).isEqualTo(bigArrayState.getLong());
                assertThat(view.getDouble()).isEqualTo(bigArrayState.getDouble());
                assertThat(view.isFlag()).isEqualTo(bigArrayState.isFlag());
                assertThat(view.getByte()).isEqualTo(bigArrayState.getByte());
                assertThat(view.getInt()).isEqualTo(bigArrayState.getInt());
                assertThat(view.getRare()).isEqualTo(bigArrayState.getRare());
                ((GroupedAccumulatorState) flatState).setGroupId(groupId);
                assertThat(flatState.getLong()).isEqualTo(bigArrayState.getLong());
                assertThat(flatState.getDouble()).isEqualTo(bigArrayState.getDouble());
                assertThat(flatState.isFlag()).isEqualTo(bigArrayState.isFlag());
                assertThat(flatState.getByte()).isEqualTo(bigArrayState.getByte());
                assertThat(flatState.getInt()).isEqualTo(bigArrayState.getInt());
                assertThat(flatState.getRare()).isEqualTo(bigArrayState.getRare());
                if (groupId % 3 == state) {
                    assertThat(flatState.getLong()).isEqualTo(7);
                    assertThat(flatState.getDouble()).isEqualTo(1.5);
                    assertThat(flatState.isFlag()).isTrue();
                }
            }
        }

        // the rows are accounted by their owner, and the array of the rarely non-zero field by the
        // state, which creates it only once the field is set to a value other than zero
        LongBigArray rareValues = new LongBigArray();
        rareValues.ensureCapacity(groupCount);
        assertThat(flatStates.get(0).getEstimatedSize()).isEqualTo(instanceSize(flatStates.get(0).getClass()) + rareValues.sizeOf());
        assertThat(flatStates.get(1).getEstimatedSize()).isEqualTo(instanceSize(flatStates.get(1).getClass()));

        // the overflow counters of decimal sum and average stay out of the row, so a group's row
        // costs the bytes of their per-field states: a null flag and a 128-bit sum, and a count
        // and a 128-bit sum
        List<FlatStateFactory<?>> decimalFactories = ImmutableList.of(
                (FlatStateFactory<?>) StateCompiler.generateStateFactory(LongDecimalWithOverflowState.class),
                (FlatStateFactory<?>) StateCompiler.generateStateFactory(LongDecimalWithOverflowAndLongState.class));
        assertThat(FlatAggregationStateLayout.create(decimalFactories).orElseThrow().rowSize()).isEqualTo(17 + 24);

        // a row larger than a slab would make every slab a humongous allocation, so the states stay per field
        int statesPastSlab = MAX_SLAB_BYTES / (flatFactory.wideWidth() + flatFactory.narrowWidth()) + 1;
        assertThat(FlatAggregationStateLayout.create(nCopies(statesPastSlab, flatFactory))).isEmpty();

        assertThat(StateCompiler.generateStateFactory(TestComplexState.class)).isNotInstanceOf(FlatStateFactory.class);
    }

    @Test
    public void testInvalidFlatStateDeclarations()
    {
        assertThatThrownBy(() -> StateCompiler.generateStateFactory(RarelyNonZeroDoubleState.class))
                .hasMessage("getValue does not return a long, but is annotated with @RarelyNonZero");
        assertThatThrownBy(() -> StateCompiler.generateStateFactory(RarelyNonZeroInitialValueState.class))
                .hasMessage("getValue is annotated with @RarelyNonZero, so it cannot have an initial value");
        assertThatThrownBy(() -> StateCompiler.generateStateFactory(RarelyNonZeroSetterState.class))
                .hasMessage("@RarelyNonZero not allowed on setter");
        // a hand-written factory can declare its states flattenable only if every field is fixed-width
        assertThatThrownBy(() -> StateCompiler.withFlatStates(SliceState.class, FlattenableStateFactory.class))
                .hasMessageContaining("field Slice is not fixed-width");
    }

    @Test
    public void testInOutFlatState()
    {
        // values of the last three types are objects kept in their flat form
        List<Type> types = ImmutableList.of(BIGINT, DOUBLE, BOOLEAN, createDecimalType(38, 2), TIMESTAMP_TZ_NANOS, UuidType.UUID);
        List<Block> values = ImmutableList.of(
                createLongsBlock(null, 5L, -3L),
                createDoublesBlock(null, 2.5, -0.5),
                createBooleansBlock(null, true, false),
                nativeValuesBlock(types.get(3), null, Int128.valueOf(5), Int128.valueOf("-1234567890123456789012345678901234567")),
                nativeValuesBlock(types.get(4), null, LongTimestampWithTimeZone.fromEpochMillisAndFraction(1_000, 123_000, UTC_KEY), LongTimestampWithTimeZone.fromEpochMillisAndFraction(-5, 999_000, getTimeZoneKey("Asia/Kathmandu"))),
                nativeValuesBlock(types.get(5), null, javaUuidToTrinoUuid(new UUID(1, 2)), javaUuidToTrinoUuid(new UUID(-3, 4))));

        List<AccumulatorStateFactory<InOut>> factories = types.stream()
                .map(StateCompiler::generateInOutStateFactory)
                .collect(toImmutableList());
        List<FlatStateFactory<?>> flatFactories = factories.stream()
                .map(factory -> (FlatStateFactory<?>) factory)
                .collect(toImmutableList());
        FlatAggregationStateLayout layout = FlatAggregationStateLayout.create(flatFactories).orElseThrow();
        // 8-byte bigint and double values, three 16-byte flat slots (one holds timestamp with time
        // zone's 12-byte flat form), then the six null flags and the boolean value, with no unused
        // bytes after them
        assertThat(layout.rowSize()).isEqualTo(71);
        FlatStateRows rows = layout.createRows();

        List<InOut> flatStates = layout.createStates(rows).stream()
                .map(InOut.class::cast)
                .collect(toImmutableList());
        List<InOut> bigArrayStates = new ArrayList<>();
        List<InOut> otherStates = new ArrayList<>();
        List<InOut> nullStates = new ArrayList<>();
        for (int i = 0; i < types.size(); i++) {
            bigArrayStates.add(factories.get(i).createGroupedState());
            InOut otherState = factories.get(i).createSingleState();
            otherState.set(values.get(i), 2);
            otherStates.add(otherState);
            nullStates.add(factories.get(i).createSingleState());
        }

        // cross the first slab's growth steps and a slab boundary
        int groupCount = rows.records().mask() + 1 + 3;
        for (int groupId = 0; groupId < groupCount; groupId++) {
            for (int i = 0; i < types.size(); i++) {
                for (InOut state : ImmutableList.of(flatStates.get(i), bigArrayStates.get(i))) {
                    GroupedAccumulatorState grouped = (GroupedAccumulatorState) state;
                    grouped.ensureCapacity(groupId + 1);
                    grouped.setGroupId(groupId);
                    switch ((groupId + i) % 5) {
                        case 0 -> {}
                        case 1 -> state.set(values.get(i), 1);
                        case 2 -> {
                            state.set(values.get(i), 2);
                            state.set(values.get(i), 0);
                        }
                        case 3 -> state.set(otherStates.get(i));
                        default -> {
                            state.set(values.get(i), 1);
                            state.set(nullStates.get(i));
                        }
                    }
                }
            }
        }

        for (int i = 0; i < types.size(); i++) {
            Type type = types.get(i);
            BlockBuilder flatOutput = type.createBlockBuilder(null, groupCount);
            BlockBuilder bigArrayOutput = type.createBlockBuilder(null, groupCount);
            for (int groupId = 0; groupId < groupCount; groupId++) {
                InOut flatState = flatStates.get(i);
                InOut bigArrayState = bigArrayStates.get(i);
                ((GroupedAccumulatorState) flatState).setGroupId(groupId);
                ((GroupedAccumulatorState) bigArrayState).setGroupId(groupId);
                assertThat(flatState.isNull()).isEqualTo(bigArrayState.isNull());
                assertThat(inOutValue(flatState)).isEqualTo(inOutValue(bigArrayState));
                flatState.get(flatOutput);
                bigArrayState.get(bigArrayOutput);
            }
            assertBlockEquals(type, flatOutput.build(), bigArrayOutput.build());
            assertThat(flatStates.get(i).getType()).isEqualTo(type);
        }

        assertThat(StateCompiler.generateInOutStateFactory(VARCHAR)).isNotInstanceOf(FlatStateFactory.class);
        // a row is rebuilt from its flat form on every read, so it keeps its own state
        assertThat(StateCompiler.generateInOutStateFactory(RowType.anonymousRow(BIGINT, DOUBLE))).isNotInstanceOf(FlatStateFactory.class);
        assertThat(StateCompiler.generateInOutStateFactory(new FixedWidthTypeWithoutFlatOperators())).isNotInstanceOf(FlatStateFactory.class);
    }

    // a view of the group's row at a state's placement, reading fields kept outside the row from the state
    private static AccumulatorState view(MethodHandle viewConstructor, FlatStateRows rows, int groupId, GroupedAccumulatorState state)
    {
        try {
            return (AccumulatorState) viewConstructor.invokeExact(rows.records().slab(groupId), rows.records().offset(groupId), groupId, state);
        }
        catch (Throwable e) {
            throwIfUnchecked(e);
            throw new RuntimeException(e);
        }
    }

    // the value through the typed getter that min, max, and copying from another state use
    private static Object inOutValue(InOut state)
    {
        InternalDataAccessor accessor = (InternalDataAccessor) state;
        Class<?> javaType = state.getType().getJavaType();
        if (javaType == long.class) {
            return accessor.getLongValue();
        }
        if (javaType == double.class) {
            return accessor.getDoubleValue();
        }
        if (javaType == boolean.class) {
            return accessor.getBooleanValue();
        }
        return accessor.getObjectValue();
    }

    private static Block nativeValuesBlock(Type type, Object... values)
    {
        BlockBuilder blockBuilder = type.createBlockBuilder(null, values.length);
        for (Object value : values) {
            writeNativeValue(type, blockBuilder, value);
        }
        return blockBuilder.build();
    }

    private static Slice toSlice(double... values)
    {
        Slice slice = Slices.allocate(values.length * Double.BYTES);
        SliceOutput output = slice.getOutput();
        for (double value : values) {
            output.writeDouble(value);
        }
        return slice;
    }

    public interface TestSimpleState
            extends AccumulatorState
    {
        long getLong();

        void setLong(long value);

        double getDouble();

        void setDouble(double value);
    }

    public interface TestFlatState
            extends AccumulatorState
    {
        @InitialLongValue(7)
        long getLong();

        void setLong(long value);

        @InitialDoubleValue(1.5)
        double getDouble();

        void setDouble(double value);

        @InitialBooleanValue(true)
        boolean isFlag();

        void setFlag(boolean value);

        byte getByte();

        void setByte(byte value);

        int getInt();

        void setInt(int value);

        @RarelyNonZero
        long getRare();

        void setRare(long value);
    }

    public interface RarelyNonZeroDoubleState
            extends AccumulatorState
    {
        @RarelyNonZero
        double getValue();

        void setValue(double value);
    }

    public interface RarelyNonZeroInitialValueState
            extends AccumulatorState
    {
        @RarelyNonZero
        @InitialLongValue(1)
        long getValue();

        void setValue(long value);
    }

    public interface RarelyNonZeroSetterState
            extends AccumulatorState
    {
        long getValue();

        @RarelyNonZero
        void setValue(long value);
    }

    public interface TestComplexState
            extends AccumulatorState
    {
        double getDouble();

        void setDouble(double value);

        boolean getBoolean();

        void setBoolean(boolean value);

        long getLong();

        void setLong(long value);

        byte getByte();

        void setByte(byte value);

        int getInt();

        void setInt(int value);

        Slice getSlice();

        void setSlice(Slice slice);

        Slice getAnotherSlice();

        void setAnotherSlice(Slice slice);

        Slice getYetAnotherSlice();

        void setYetAnotherSlice(Slice slice);

        Block getBlock();

        void setBlock(Block block);

        SqlMap getSqlMap();

        void setSqlMap(SqlMap sqlMap);

        SqlRow getSqlRow();

        void setSqlRow(SqlRow sqlRow);
    }

    public interface BooleanState
            extends AccumulatorState
    {
        boolean isBoolean();

        void setBoolean(boolean value);
    }

    public interface ByteState
            extends AccumulatorState
    {
        byte getByte();

        void setByte(byte value);
    }

    public interface SliceState
            extends AccumulatorState
    {
        Slice getSlice();

        void setSlice(Slice slice);
    }

    /**
     * A plugin type that declares a fixed-size flat form but no flat read and write operators.
     */
    private static final class FixedWidthTypeWithoutFlatOperators
            extends AbstractType
            implements FixedWidthType
    {
        private FixedWidthTypeWithoutFlatOperators()
        {
            super(new TypeDescriptor("fixed_width_without_flat_operators"), Object.class, Int128ArrayBlock.class);
        }

        @Override
        public int getFixedSize()
        {
            return Int128.SIZE;
        }

        @Override
        public int getFlatFixedSize()
        {
            return Int128.SIZE;
        }

        @Override
        public BlockBuilder createBlockBuilder(BlockBuilderStatus blockBuilderStatus, int expectedEntries)
        {
            return new Int128ArrayBlockBuilder(blockBuilderStatus, expectedEntries);
        }

        @Override
        public BlockBuilder createFixedSizeBlockBuilder(int positionCount)
        {
            return new Int128ArrayBlockBuilder(null, positionCount);
        }

        @Override
        public Object getObjectValue(Block block, int position)
        {
            throw new UnsupportedOperationException();
        }
    }
}
