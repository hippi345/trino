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
package io.trino.operator;

import com.google.common.collect.ImmutableList;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.HyperLogLogType.HYPER_LOG_LOG;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.RowType.anonymousRow;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.util.StructuralTestUtil.arrayBlockOf;
import static io.trino.util.StructuralTestUtil.mapType;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.toIntExact;
import static java.util.Arrays.asList;
import static java.util.Collections.nCopies;
import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static org.assertj.core.api.Assertions.assertThat;

class TestFlatHashStrategyCompiler
{
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();

    @Test
    void test()
    {
        // this will work with 100K columns, but that uses too much memory for the CI
        FlatHashStrategyCompiler.compileFlatHashStrategy(nCopies(2_001, BIGINT), TYPE_OPERATORS);
        FlatHashStrategyCompiler.compileFlatHashStrategy(nCopies(2_001, VARCHAR), TYPE_OPERATORS);
    }

    @Test
    public void testMultiChunkIdenticalAndHash()
    {
        int[] testColumns = {
                FlatHashStrategyCompiler.COLUMNS_PER_CHUNK - 1,
                FlatHashStrategyCompiler.COLUMNS_PER_CHUNK,
                FlatHashStrategyCompiler.COLUMNS_PER_CHUNK + 1,
        };
        for (int columns : testColumns) {
            // All variable width, mix of nulls and non nulls
            testVariableWidthColumns(columns);
            // All fixed width
            testFixedWidthColumns(columns);
        }
    }

    @Test
    void testValueEqual()
    {
        // = never matches NaN, while IS NOT DISTINCT FROM does
        assertKeyComparison(List.of(DOUBLE), List.of(Double.NaN), List.of(Double.NaN), false, true);
        assertKeyComparison(List.of(REAL), List.of(Float.NaN), List.of(Float.NaN), false, true);
        // NaNs with different payloads hash the same, as IS NOT DISTINCT FROM requires
        assertKeyComparison(List.of(REAL), List.of(Float.NaN), List.of(intBitsToFloat(0x7FC0_0001)), false, true);
        assertKeyComparison(List.of(new ArrayType(DOUBLE)), List.of(List.of(Double.NaN)), List.of(List.of(Double.NaN)), false, true);

        // both match zeros of either sign
        assertKeyComparison(List.of(DOUBLE), List.of(0.0), List.of(-0.0), true, true);
        assertKeyComparison(List.of(REAL), List.of(0.0f), List.of(-0.0f), true, true);

        // a nested NULL makes = NULL, which is not a match, while IS NOT DISTINCT FROM matches it
        assertKeyComparison(List.of(anonymousRow(BIGINT, BIGINT)), List.of(asList(1L, null)), List.of(asList(1L, null)), false, true);
        assertKeyComparison(List.of(new ArrayType(BIGINT)), List.of(asList(1L, null)), List.of(asList(1L, null)), false, true);
        assertKeyComparison(List.of(mapType(BIGINT, BIGINT)), List.of(singletonMap(1L, null)), List.of(singletonMap(1L, null)), false, true);
        assertKeyComparison(List.of(new ArrayType(BIGINT)), List.of(asList(1L, null)), List.of(asList(2L, null)), false, false);

        // a top-level NULL never matches under =
        assertKeyComparison(List.of(BIGINT), singletonList(null), singletonList(null), false, true);
        assertKeyComparison(List.of(VARCHAR), singletonList(null), singletonList(null), false, true);

        // values without NULL or NaN compare the same under both
        assertKeyComparison(List.of(BIGINT), List.of(5L), List.of(5L), true, true);
        assertKeyComparison(List.of(BIGINT), List.of(5L), List.of(6L), false, false);
        assertKeyComparison(List.of(anonymousRow(BIGINT, DOUBLE)), List.of(List.of(1L, 2.0)), List.of(List.of(1L, 2.0)), true, true);
        assertKeyComparison(List.of(mapType(BIGINT, VARCHAR)), List.of(singletonMap(1L, "a")), List.of(singletonMap(1L, "a")), true, true);

        // variable width keys of mixed lengths, where each comparison must find the next key's variable width data
        List<Type> mixedTypes = List.of(VARCHAR, BIGINT, VARCHAR, VARCHAR, DOUBLE);
        String longValue = "a value long enough to be stored in the variable width chunk";
        assertKeyComparison(mixedTypes, List.of(longValue, 1L, "", "short", 1.5), List.of(longValue, 1L, "", "short", 1.5), true, true);
        assertKeyComparison(mixedTypes, List.of(longValue, 1L, "", "short", 1.5), List.of(longValue, 1L, "", "shorT", 1.5), false, false);
        assertKeyComparison(mixedTypes, List.of(longValue, 1L, "", "short", Double.NaN), List.of(longValue, 1L, "", "short", Double.NaN), false, true);
    }

    private static void assertKeyComparison(List<Type> types, List<?> left, List<?> right, boolean equal, boolean identical)
    {
        Block[] leftBlocks = createSingleRowBlocks(types, left);
        Block[] rightBlocks = createSingleRowBlocks(types, right);

        FlatHashStrategy hashStrategy = FlatHashStrategyCompiler.compileFlatHashStrategy(types, TYPE_OPERATORS);
        FlatRow leftIdentical = FlatRow.write(hashStrategy, leftBlocks, 0, 0);
        assertThat(hashStrategy.valueIdentical(leftIdentical.fixedChunk(), 0, leftIdentical.variableChunk(), 0, rightBlocks, 0)).isEqualTo(identical);

        FlatJoinKeyStrategy joinKeyStrategy = FlatHashStrategyCompiler.compileFlatJoinKeyStrategy(types, TYPE_OPERATORS);
        FlatRow leftFlat = FlatRow.write(joinKeyStrategy, leftBlocks, 0, 0);
        // the right row sits at other offsets, so each side must track its own variable width data
        FlatRow rightFlat = FlatRow.write(joinKeyStrategy, rightBlocks, 3, 7);
        assertThat(joinKeyStrategy.valueEqual(leftFlat.fixedChunk(), 0, leftFlat.variableChunk(), 0, rightBlocks, 0)).isEqualTo(equal);
        assertThat(joinKeyStrategy.flatValueEqual(leftFlat.fixedChunk(), 0, leftFlat.variableChunk(), 0, rightFlat.fixedChunk(), 3, rightFlat.variableChunk(), 7)).isEqualTo(equal);

        // a hash table finds a match by hash, so rows that match must hash the same
        if (identical) {
            assertThat(hashStrategy.hash(rightBlocks, 0)).isEqualTo(hashStrategy.hash(leftIdentical.fixedChunk(), 0, leftIdentical.variableChunk(), 0));
        }
        if (equal) {
            assertThat(joinKeyStrategy.hash(rightBlocks, 0)).isEqualTo(joinKeyStrategy.hash(leftFlat.fixedChunk(), 0, leftFlat.variableChunk(), 0));
            assertThat(joinKeyStrategy.hash(rightFlat.fixedChunk(), 3, rightFlat.variableChunk(), 7)).isEqualTo(joinKeyStrategy.hash(leftFlat.fixedChunk(), 0, leftFlat.variableChunk(), 0));
        }
    }

    private record FlatRow(byte[] fixedChunk, byte[] variableChunk)
    {
        static FlatRow write(FlatRowCodec codec, Block[] blocks, int fixedOffset, int variableOffset)
        {
            byte[] fixedChunk = new byte[fixedOffset + codec.getTotalFlatFixedLength()];
            byte[] variableChunk = new byte[variableOffset + codec.getTotalVariableWidth(blocks, 0)];
            codec.writeFlat(blocks, 0, fixedChunk, fixedOffset, variableChunk, variableOffset);
            return new FlatRow(fixedChunk, variableChunk);
        }
    }

    @Test
    void testRowCodecForNonComparableTypes()
    {
        // a join stores payload columns of any type, including types that cannot be hashed or compared
        List<Type> types = List.of(HYPER_LOG_LOG, BIGINT);
        FlatRowCodec codec = FlatHashStrategyCompiler.compileFlatRowCodec(types, TYPE_OPERATORS);
        Block[] blocks = createSingleRowBlocks(types, List.of(new byte[] {1, 2, 3}, 5L));
        FlatRow row = FlatRow.write(codec, blocks, 0, 0);

        BlockBuilder[] blockBuilders = types.stream().map(type -> type.createBlockBuilder(null, 1)).toArray(BlockBuilder[]::new);
        codec.readFlat(row.fixedChunk(), 0, row.variableChunk(), 0, blockBuilders);
        for (int i = 0; i < types.size(); i++) {
            assertBlockEquals(types.get(i), blockBuilders[i].build(), blocks[i]);
        }
    }

    private static Block[] createSingleRowBlocks(List<Type> types, List<?> values)
    {
        ImmutableList.Builder<Block> blocks = ImmutableList.builder();
        for (int i = 0; i < types.size(); i++) {
            blocks.add(arrayBlockOf(types.get(i), values.get(i)));
        }
        return blocks.build().toArray(Block[]::new);
    }

    private static void testVariableWidthColumns(int columns)
    {
        Block[] variableBlocks = createVariableWidthTestColumns(columns);
        FlatHashStrategy hashStrategy = FlatHashStrategyCompiler.compileFlatHashStrategy(nCopies(columns, VARCHAR), TYPE_OPERATORS);
        byte[] fixedChunk = new byte[hashStrategy.getTotalFlatFixedLength()];
        int variableLength = toIntExact(Arrays.stream(variableBlocks).mapToLong(block -> VARCHAR.getFlatVariableWidthSize(block, 0)).sum());
        byte[] variableChunk = new byte[variableLength];
        hashStrategy.writeFlat(variableBlocks, 0, fixedChunk, 0, variableChunk, 0);
        assertThat(hashStrategy.valueIdentical(fixedChunk, 0, variableChunk, 0, variableBlocks, 0)).isTrue();

        long blocksHash = hashStrategy.hash(variableBlocks, 0);
        assertThat(hashStrategy.hash(fixedChunk, 0, variableChunk, 0)).isEqualTo(blocksHash);
    }

    private static void testFixedWidthColumns(int columns)
    {
        Block[] fixedBlocks = createFixedWidthTestColumns(columns);
        FlatHashStrategy hashStrategy = FlatHashStrategyCompiler.compileFlatHashStrategy(nCopies(columns, BIGINT), TYPE_OPERATORS);
        byte[] fixedChunk = new byte[hashStrategy.getTotalFlatFixedLength()];
        byte[] variableChunk = null;
        hashStrategy.writeFlat(fixedBlocks, 0, fixedChunk, 0, fixedChunk, 0);
        assertThat(hashStrategy.valueIdentical(fixedChunk, 0, variableChunk, 0, fixedBlocks, 0)).isTrue();

        long blocksHash = hashStrategy.hash(fixedBlocks, 0);
        assertThat(hashStrategy.hash(fixedChunk, 0, variableChunk, 0)).isEqualTo(blocksHash);
    }

    private static Block[] createVariableWidthTestColumns(int columns)
    {
        Block nonNullBlock = createStringsBlock("test string");
        Block nullsBlock = VARCHAR.createBlockBuilder(null, 1).appendNull().buildValueBlock();
        Block[] blocks = new Block[columns];
        for (int i = 0; i < columns; i++) {
            blocks[i] = i % 2 == 0 ? nullsBlock : nonNullBlock;
        }
        return blocks;
    }

    private static Block[] createFixedWidthTestColumns(int columns)
    {
        Block nonNullBlock = createLongsBlock((long) Integer.MAX_VALUE + 1);
        Block nullsBlock = BIGINT.createBlockBuilder(null, 1).appendNull().buildValueBlock();
        Block[] blocks = new Block[columns];
        for (int i = 0; i < columns; i++) {
            blocks[i] = i % 2 == 0 ? nullsBlock : nonNullBlock;
        }
        return blocks;
    }
}
