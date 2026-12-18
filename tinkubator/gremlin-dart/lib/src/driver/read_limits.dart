// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

/// Bounds on what a `Connection` accepts in a GraphBinary response.
///
/// A response that goes past one of them fails with a [FormatException]
/// naming the limit, the value read and its offset, and the connection it
/// arrived on is closed. Every field must be at least 1; a connection given a
/// smaller value throws an [ArgumentError] naming the field.
///
/// [maxValueLength] and [maxBulkedListLength] have the defaults of the Java
/// driver's `GraphBinaryReadLimits`; the other limits are specific to this
/// driver.
class GraphBinaryReadLimits {
  /// Most bytes in one String, BigInteger, BigDecimal unscaled value or
  /// Binary value.
  final int maxValueLength;

  /// Most elements a bulked list or bulked set expands to, and the largest
  /// bulk of one result in a bulked response.
  final int maxBulkedListLength;

  /// Largest count prefix of any collection, nested ones included: List,
  /// Set, Map entries, BulkSet entries, Tree entries, Path labels and
  /// objects, element property lists and the vertex and edge lists of a
  /// Graph.
  final int maxCollectionLength;

  /// Deepest nesting of collections, maps and elements.
  final int maxNestingDepth;

  /// Most values decoded, each nested value counted once. In
  /// `Connection.submit` this is per response, and a result with bulk b
  /// counts b; in `Connection.stream` it is per result.
  final int maxDecodedValues;

  /// Most bytes of one result, from its type code through its last byte,
  /// its bulk included in a bulked response.
  final int maxTopLevelValueBytes;

  /// Most bytes of the whole response body after it is inflated, framing
  /// and status included.
  ///
  /// It also caps what the driver retains of a response while it is read:
  /// at most `maxResponseBytes + 1 MiB + 264192` bytes, that is 1 MiB of
  /// unread bytes in blocks the driver owns, the rest of a `dart:io` chunk
  /// that did not fit in them (at most `maxResponseBytes`), and the output
  /// of one 256-byte slice of a deflated body (at most 264192 bytes). The
  /// chunk `dart:io` is delivering comes on top: `dart:io` allocates and
  /// sizes it, so this limit does not cap it, but a chunk whose backing
  /// buffer is larger than this limit is never kept, only a copy of its
  /// bytes.
  final int maxResponseBytes;

  const GraphBinaryReadLimits({
    this.maxValueLength = 64 * 1024 * 1024,
    this.maxBulkedListLength = 1 << 24,
    this.maxCollectionLength = 1 << 24,
    this.maxNestingDepth = 512,
    this.maxDecodedValues = 1 << 26,
    this.maxTopLevelValueBytes = 1 << 30,
    this.maxResponseBytes = 1 << 30,
  });
}
