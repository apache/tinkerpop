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

import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import 'package:uuid/uuid_value.dart';

import '../../../driver/byte_queue.dart';
import '../../../driver/read_limits.dart';
import '../../../driver/response_body.dart';
import '../../../driver/response_error.dart';
import '../../../process/traversal.dart';
import '../../../structure/graph.dart';
import '../../../structure/pdt.dart';
import 'data_type.dart';

/// Reads GraphBinary values and responses.
///
/// A response is read from a [ByteSource] as its bytes arrive: each result
/// is decoded as soon as its bytes are there, and a read waits only for the
/// bytes it needs. Every read limit is checked against consumed-byte offsets
/// and value counts before the read waits, so how the body is split into
/// chunks does not change which response fails or where.
class GraphBinaryReader {
  static const String _mimeType = 'application/vnd.graphbinary-v4.0';
  static const int _version = 0x84;
  static const Object _endOfStream = Object();

  /// The bounds every read checks before it reads, allocates or iterates.
  final GraphBinaryReadLimits limits;

  /// The adapters that provider-defined types are read through.
  final PdtRegistry? pdtRegistry;

  GraphBinaryReader([
    this.limits = const GraphBinaryReadLimits(),
    this.pdtRegistry,
  ]);

  String get mimeType => _mimeType;

  /// Decodes a single fully-qualified value previously encoded by
  /// [GraphBinaryWriter.encodeValue].
  Future<dynamic> decodeValue(Uint8List bytes) => _GraphBinaryValueReader(
    BufferSource(bytes),
    limits,
    pdtRegistry,
  ).readAny();

  Future<Map<String, dynamic>> readResponse(Uint8List bytes) =>
      decodeResponse(bytes);

  /// Decodes a whole response body that is already in memory.
  ///
  /// [limits].maxDecodedValues counts the values of the whole response, a
  /// result with bulk b counting b, unless [perResult] is true; then it
  /// counts the values of each result, its bulk not multiplying them.
  /// Throws a [FormatException] when the bytes cannot be decoded or go past
  /// one of [limits].
  Future<Map<String, dynamic>> decodeResponse(
    Uint8List bytes, {
    bool perResult = false,
  }) async {
    if (bytes.isEmpty) {
      throw ArgumentError('GraphBinary response is empty.');
    }
    final data = <dynamic>[];
    final reader = _GraphBinaryValueReader(
      BufferSource(bytes),
      limits,
      pdtRegistry,
    );
    final bulked = await _readHeader(reader);
    while (!await reader.atEndMarker()) {
      final (value, bulk) = await _readResult(reader, bulked, perResult);
      data.add(bulked ? {'v': value, 'bulk': bulk} : value);
    }
    final status = await _readEnd(reader);
    return {
      'status': status,
      'result': {'data': data, 'bulked': bulked},
    };
  }

  /// The results of the response read from [source], each yielded as soon
  /// as it is decoded, then a [ResponseException] when the status after
  /// them is a failure.
  ///
  /// With [perResult], maxDecodedValues counts the values of each result and
  /// a result of a bulked response is a [Traverser] with its bulk. Without
  /// it the count is over the whole response and a result with bulk b is
  /// yielded b times, counting b. A body with no bytes has no results.
  Stream<dynamic> readResults(
    ByteSource source, {
    required bool perResult,
  }) async* {
    if (!await source.fill(1)) return;
    final reader = _GraphBinaryValueReader(source, limits, pdtRegistry);
    final bulked = await _readHeader(reader);
    while (!await reader.atEndMarker()) {
      final (value, bulk) = await _readResult(reader, bulked, perResult);
      if (!bulked) {
        yield value;
      } else if (perResult) {
        yield Traverser(value, bulk);
      } else {
        for (var i = 0; i < bulk; i++) {
          yield value;
        }
      }
    }
    ResponseException.throwIfFailed(await _readEnd(reader));
  }

  /// The results of the response [source] delivers, as [readResults] with
  /// perResult yields them.
  Stream<dynamic> readResponseStream(Stream<List<int>> source) => readResults(
    ResponseBody(
      source,
      deflate: false,
      maxResponseBytes: limits.maxResponseBytes,
    ),
    perResult: true,
  );

  // Reads the version byte and the bulked flag.
  Future<bool> _readHeader(_GraphBinaryValueReader reader) async {
    final version = await reader.readUint8();
    if (version != _version) {
      throw FormatException(
        'Unsupported GraphBinary version: 0x${version.toRadixString(16)}',
      );
    }
    return await reader.readUint8() == 0x01;
  }

  // Reads one top-level result and its bulk, 1 when not [bulked].
  Future<(dynamic, int)> _readResult(
    _GraphBinaryValueReader reader,
    bool bulked,
    bool perResult,
  ) async {
    reader.startResult(perResult);
    final value = await reader.readAny();
    var bulk = 1;
    if (bulked) {
      bulk = await reader.readResponseBulk();
      if (!perResult) reader.countCopies(bulk - 1);
    }
    reader.endResult();
    return (value, bulk);
  }

  // Reads the end marker and the status after it.
  Future<Map<String, dynamic>> _readEnd(_GraphBinaryValueReader reader) async {
    if (!identical(await reader.readAny(), _endOfStream)) {
      throw const FormatException('Expected the GraphBinary end marker');
    }
    return _readStatus(reader);
  }

  Future<Map<String, dynamic>> _readStatus(
    _GraphBinaryValueReader reader,
  ) async {
    final code = await reader.readInt32();
    final message = await reader.readNullableBareString();
    final exception = await reader.readNullableBareString();
    return {'code': code, 'message': message, 'exception': exception};
  }
}

class _GraphBinaryValueReader {
  static const int _bulkFlag = 0x02;

  final ByteSource _source;
  final ByteQueue _queue;
  final GraphBinaryReadLimits _limits;
  final PdtRegistry? _pdtRegistry;

  // Bytes consumed so far.
  int _offset = 0;

  // Collections, maps and elements being read, the current one included.
  int _depth = 0;

  // Values decoded so far: in the response, or in the current result.
  int _decoded = 0;

  // Where the top-level result being read starts, or null outside one.
  int? _resultStart;

  _GraphBinaryValueReader(this._source, this._limits, this._pdtRegistry)
    : _queue = _source.queue;

  /// Whether the next value is the end marker that follows the results.
  Future<bool> atEndMarker() async {
    await _require(1);
    return _queue.peekUint8() == DataType.marker.code;
  }

  /// Starts measuring a top-level result against maxTopLevelValueBytes, and
  /// with [perResult] starts counting its values from 0.
  void startResult(bool perResult) {
    _resultStart = _offset;
    if (perResult) _decoded = 0;
  }

  void endResult() => _resultStart = null;

  /// Reads the bulk of a result in a bulked response: a Long, between 1 and
  /// maxBulkedListLength. It is not counted as a value.
  Future<int> readResponseBulk() async {
    final offset = _offset;
    final bulk = await _readAnyValue(false);
    if (bulk is! int) {
      throw FormatException(
        'GraphBinary result bulk at offset $offset is not a Long: $bulk',
      );
    }
    _checkBulk(bulk, offset);
    if (bulk > _limits.maxBulkedListLength) {
      throw _limitError(
        'maxBulkedListLength',
        _limits.maxBulkedListLength,
        'result bulk',
        bulk,
        offset,
      );
    }
    return bulk;
  }

  /// Counts [copies] more values against maxDecodedValues.
  void countCopies(int copies) {
    if (_decoded + copies > _limits.maxDecodedValues) {
      throw _limitError(
        'maxDecodedValues',
        _limits.maxDecodedValues,
        'decoded values',
        _decoded + copies,
        _offset,
      );
    }
    _decoded += copies;
  }

  Future<int> readUint8() async {
    await _require(1);
    _offset++;
    return _queue.readUint8();
  }

  Future<int> readInt8() async => (await _fixed(1)).getInt8(0);

  Future<int> readInt16() async => (await _fixed(2)).getInt16(0, Endian.big);

  Future<int> readInt32() async => (await _fixed(4)).getInt32(0, Endian.big);

  Future<int> readInt64() async => (await readBigInt64()).toInt();

  Future<BigInt> readBigInt64() async {
    final data = await _fixed(8);
    BigInt value = BigInt.zero;
    for (var i = 0; i < 8; i++) {
      value = (value << 8) | BigInt.from(data.getUint8(i));
    }
    if ((data.getUint8(0) & 0x80) != 0) {
      value -= BigInt.one << 64;
    }
    return value;
  }

  Future<double> readFloat32() async =>
      (await _fixed(4)).getFloat32(0, Endian.big);

  Future<double> readFloat64() async =>
      (await _fixed(8)).getFloat64(0, Endian.big);

  // Consumes [count] bytes, a fixed width of at most 16, once they are
  // there; read the result before the next read.
  Future<ByteData> _fixed(int count) async {
    await _require(count);
    _offset += count;
    return _queue.readData(count);
  }

  /// Consumes [length] bytes and returns a copy of them, taking them from
  /// the queue as they arrive.
  Future<Uint8List> readBytes(int length) async {
    if (length < 0) {
      throw FormatException('Negative byte length: $length at offset $_offset');
    }
    _checkResultSize(length);
    if (_queue.length >= length) {
      _offset += length;
      return _queue.read(length);
    }
    final bytes = BytesBuilder(copy: false);
    var left = length;
    while (left > 0) {
      if (_queue.length == 0) await _require(1);
      final n = _queue.length < left ? _queue.length : left;
      bytes.add(_queue.read(n));
      _offset += n;
      left -= n;
    }
    return bytes.takeBytes();
  }

  Future<dynamic> readAny() => _readAnyValue(true);

  // Reads a fully qualified value; with [counted], the value counts against
  // maxDecodedValues, checked before it is decoded. The end marker is not a
  // value.
  Future<dynamic> _readAnyValue(bool counted) async {
    final position = _offset;
    final typeCode = await readUint8();
    final type = DataType.fromCode(typeCode);
    if (type == null) {
      throw FormatException(
        'Unknown GraphBinary type 0x${typeCode.toRadixString(16)} at $position',
      );
    }
    if (counted && type != DataType.marker) countCopies(1);

    final valueFlag = await readUint8();
    if (valueFlag == 0x01) return null;
    if (valueFlag != 0x00) {
      if (valueFlag == _bulkFlag &&
          (type == DataType.list ||
              type == DataType.set_ ||
              type == DataType.map)) {
        // valid - 0x02 marks bulked lists/sets and ordered maps
      } else {
        throw FormatException(
          'Unexpected value flag 0x${valueFlag.toRadixString(16)} '
          'for type ${type.name} at $position',
        );
      }
    }

    return _readValue(type, valueFlag);
  }

  Future<String?> readNullableBareString() async {
    final flag = await readUint8();
    if (flag == 0x01) return null;
    if (flag != 0x00) {
      throw FormatException(
        'Unexpected nullable string flag 0x${flag.toRadixString(16)}',
      );
    }
    return _readString();
  }

  Future<dynamic> _readValue(DataType type, int valueFlag) {
    switch (type) {
      case DataType.list:
      case DataType.set_:
      case DataType.map:
      case DataType.vertex:
      case DataType.edge:
      case DataType.vertexProperty:
      case DataType.property:
      case DataType.graph:
      case DataType.path:
      case DataType.tree:
      case DataType.bulkSet:
      case DataType.compositePdt:
        return _nested(() => _readNested(type, valueFlag));
      default:
        return _readScalar(type);
    }
  }

  // Reads the members of a collection, map or element one level deeper,
  // failing before the first member once maxNestingDepth is reached.
  Future<T> _nested<T>(Future<T> Function() read) async {
    if (_depth >= _limits.maxNestingDepth) {
      throw _limitError(
        'maxNestingDepth',
        _limits.maxNestingDepth,
        'nesting depth',
        _depth + 1,
        _offset,
      );
    }
    _depth++;
    try {
      final value = read();
      // A nested value completes inside the stack of the value it is nested
      // in, so every 64 levels the completion moves to a fresh stack.
      return await (_depth % 64 == 0 ? _freshStack(value) : value);
    } finally {
      _depth--;
    }
  }

  static Future<T> _freshStack<T>(Future<T> value) {
    final result = Completer<T>();
    value.then(
      (v) => scheduleMicrotask(() => result.complete(v)),
      onError: (Object e, StackTrace s) =>
          scheduleMicrotask(() => result.completeError(e, s)),
    );
    return result.future;
  }

  Future<dynamic> _readNested(DataType type, int valueFlag) {
    switch (type) {
      case DataType.list:
        return _readList(valueFlag == _bulkFlag);
      case DataType.set_:
        return _readSet(valueFlag == _bulkFlag);
      case DataType.map:
        return _readMap();
      case DataType.vertex:
        return _readVertex();
      case DataType.edge:
        return _readEdge();
      case DataType.vertexProperty:
        return _readVertexProperty();
      case DataType.property:
        return _readProperty();
      case DataType.graph:
        return _readGraph();
      case DataType.path:
        return _readPath();
      case DataType.tree:
        return _readTree();
      case DataType.bulkSet:
        return _readBulkSet();
      case DataType.compositePdt:
        return _readCompositePdt();
      default:
        throw FormatException('Unsupported GraphBinary type: $type');
    }
  }

  Future<dynamic> _readScalar(DataType type) async {
    switch (type) {
      case DataType.int_:
        return readInt32();
      case DataType.long:
        return readInt64();
      case DataType.float_:
        return readFloat32();
      case DataType.double_:
        return readFloat64();
      case DataType.string:
        return _readString();
      case DataType.boolean:
        return _readBoolean();
      case DataType.uuid:
        return _readUuid();
      case DataType.dateTime:
        return _readDateTime();
      case DataType.binary:
        return readBytes(await _readValueLength('Binary'));
      case DataType.byte_:
        return readInt8();
      case DataType.short:
        return readInt16();
      case DataType.bigInt:
        return _readBigInt();
      case DataType.bigDecimal:
        return _readBigDecimal();
      case DataType.duration:
        return _readDuration();
      case DataType.char:
        return _readChar();
      case DataType.primitivePdt:
        return _readPrimitivePdt();
      case DataType.marker:
        final marker = await readUint8();
        if (marker != 0x00) {
          throw FormatException('Unexpected GraphBinary marker value: $marker');
        }
        return GraphBinaryReader._endOfStream;
      case DataType.t:
      case DataType.direction:
      case DataType.merge:
      case DataType.gType:
        return _readEnum(type);
      default:
        throw FormatException('Unsupported GraphBinary type: $type');
    }
  }

  Future<String> _readString() async {
    final bytes = await readBytes(await _readValueLength('String'));
    return utf8.decode(bytes);
  }

  // Reads the byte length of a String, BigInteger or Binary value and checks
  // it against maxValueLength before any of its bytes are read.
  Future<int> _readValueLength(String what) async {
    final offset = _offset;
    final length = await readInt32();
    if (length < 0 || length > _limits.maxValueLength) {
      throw _limitError(
        'maxValueLength',
        _limits.maxValueLength,
        '$what length',
        length,
        offset,
      );
    }
    return length;
  }

  // Reads a count prefix and checks it against maxCollectionLength before
  // any member is read. Nothing is allocated from the count.
  Future<int> _readCount(String what) async {
    final offset = _offset;
    final count = await readInt32();
    if (count < 0 || count > _limits.maxCollectionLength) {
      throw _limitError(
        'maxCollectionLength',
        _limits.maxCollectionLength,
        '$what count',
        count,
        offset,
      );
    }
    return count;
  }

  // Reads the bulk of a bulked list, bulked set or BulkSet entry.
  Future<int> _readBulk() async {
    final offset = _offset;
    final bulk = await readInt64();
    _checkBulk(bulk, offset);
    return bulk;
  }

  void _checkBulk(int bulk, int offset) {
    if (bulk < 1) {
      throw FormatException(
        'GraphBinary bulk $bulk at offset $offset is less than 1',
      );
    }
  }

  FormatException _limitError(
    String limit,
    int limitValue,
    String what,
    int value,
    int offset,
  ) => FormatException(
    'GraphBinary $what $value at offset $offset is outside the read limit '
    '$limit ($limitValue)',
  );

  Future<bool> _readBoolean() async {
    final value = await readUint8();
    if (value != 0x00 && value != 0x01) {
      throw FormatException('Unexpected boolean value: $value');
    }
    return value == 0x01;
  }

  Future<List<dynamic>> _readList(bool bulked) async {
    final length = await _readCount('List');
    final values = <dynamic>[];
    var expanded = 0;
    for (var i = 0; i < length; i++) {
      final value = await readAny();
      if (bulked) {
        final offset = _offset;
        final bulk = await _readBulk();
        expanded = _expand(expanded, bulk, offset);
        // The copies count as values, so maxDecodedValues bounds what nested
        // bulked lists expand to.
        countCopies(bulk - 1);
        for (var j = 0; j < bulk; j++) {
          values.add(value);
        }
      } else {
        values.add(value);
      }
    }
    return values;
  }

  // The expanded size of a bulked list or set after [bulk] more elements,
  // checked against maxBulkedListLength.
  int _expand(int expanded, int bulk, int offset) {
    if (expanded + bulk > _limits.maxBulkedListLength) {
      throw _limitError(
        'maxBulkedListLength',
        _limits.maxBulkedListLength,
        'bulked size',
        expanded + bulk,
        offset,
      );
    }
    return expanded + bulk;
  }

  Future<Set<dynamic>> _readSet(bool bulked) async {
    final length = await _readCount('Set');
    final values = <dynamic>{};
    var expanded = 0;
    for (var i = 0; i < length; i++) {
      final value = await readAny();
      if (bulked) {
        final offset = _offset;
        expanded = _expand(expanded, await _readBulk(), offset);
      }
      values.add(value);
    }
    return values;
  }

  Future<Map<dynamic, dynamic>> _readMap() async {
    final length = await _readCount('Map');
    final values = <dynamic, dynamic>{};
    for (var i = 0; i < length; i++) {
      final key = await readAny();
      values[key] = await readAny();
    }
    return values;
  }

  Future<List<Traverser<dynamic>>> _readBulkSet() async {
    final length = await _readCount('BulkSet');
    final values = <Traverser<dynamic>>[];
    for (var i = 0; i < length; i++) {
      final value = await readAny();
      values.add(Traverser(value, await _readBulk()));
    }
    return values;
  }

  Future<UuidValue> _readUuid() async {
    final bytes = await readBytes(16);
    String hex(int start, int end) => bytes
        .sublist(start, end)
        .map((b) => b.toRadixString(16).padLeft(2, '0'))
        .join();
    return UuidValue.fromString(
      '${hex(0, 4)}-${hex(4, 6)}-${hex(6, 8)}-${hex(8, 10)}-${hex(10, 16)}',
    );
  }

  Future<Vertex> _readVertex() async {
    final id = await readAny();
    final labels = _labels(await _readList(false));
    final properties = _asElementProperties(await readAny());
    return Vertex(id, labels: labels, properties: properties);
  }

  Future<Edge> _readEdge() async {
    final id = await readAny();
    final labels = _labels(await _readList(false));
    final inVId = await readAny();
    final inVLabels = _labels(await _readList(false));
    final outVId = await readAny();
    final outVLabels = _labels(await _readList(false));
    await readAny();
    final properties = _asProperties(await readAny());
    return Edge(
      id,
      Vertex(outVId, labels: outVLabels),
      Vertex(inVId, labels: inVLabels),
      labels: labels,
      properties: properties,
    );
  }

  Future<VertexProperty> _readVertexProperty() async {
    final id = await readAny();
    final key = _firstLabel(await _readList(false));
    final value = await readAny();
    await readAny();
    final properties = _asProperties(await readAny());
    return VertexProperty(id, key, value, properties: properties);
  }

  Future<Graph> _readGraph() async {
    final vertexCount = await _readCount('Graph vertex');

    final vertices = <Vertex>[];
    final verticesById = <dynamic, Vertex>{};
    for (var i = 0; i < vertexCount; i++) {
      final id = await readAny();
      final labels = _labels(await _readList(false));
      final propertyCount = await _readCount('Graph vertex property');
      final properties = <VertexProperty>[];
      for (var j = 0; j < propertyCount; j++) {
        properties.add(await _readGraphVertexProperty());
      }
      final vertex = Vertex(id, labels: labels, properties: properties);
      vertices.add(vertex);
      verticesById[id] = vertex;
    }

    final edgeCount = await _readCount('Graph edge');
    final edges = <Edge>[];
    for (var i = 0; i < edgeCount; i++) {
      final id = await readAny();
      final labels = _labels(await _readList(false));
      final inVId = await readAny();
      await readAny();
      final outVId = await readAny();
      await readAny();
      await readAny();
      final properties = _asProperties(await _readList(false));
      final inV = verticesById[inVId];
      final outV = verticesById[outVId];
      if (inV == null || outV == null) {
        throw FormatException('Graph edge $id references an unknown vertex');
      }
      edges.add(Edge(id, outV, inV, labels: labels, properties: properties));
    }
    return Graph(vertices, edges);
  }

  Future<VertexProperty> _readGraphVertexProperty() async {
    final id = await readAny();
    final key = _firstLabel(await _readList(false));
    final value = await readAny();
    await readAny();
    final properties = _asProperties(await _readList(false));
    return VertexProperty(id, key, value, properties: properties);
  }

  Future<Property> _readProperty() async {
    final key = await _readString();
    final value = await readAny();
    await readAny();
    return Property(key, value);
  }

  Future<Path> _readPath() async {
    final labelsValue = await readAny();
    final objectsValue = await readAny();
    final labels = <List<String>>[];
    if (labelsValue is List) {
      for (final item in labelsValue) {
        if (item is Set) {
          labels.add(item.map((label) => label.toString()).toList());
        } else if (item is List) {
          labels.add(item.map((label) => label.toString()).toList());
        } else {
          labels.add([item.toString()]);
        }
      }
    }
    final objects = objectsValue is List ? objectsValue : <dynamic>[];
    return Path(labels, objects);
  }

  Future<Tree> _readTree() async {
    final length = await _readCount('Tree');
    final tree = Tree();
    for (var i = 0; i < length; i++) {
      final key = await readAny();
      tree[key] = await _nested(_readTree);
    }
    return tree;
  }

  // Reads a CompositePDT, its fields first, so a provider-defined type among
  // them is converted before the adapter for this one sees it.
  Future<Object> _readCompositePdt() async {
    final offset = _offset;
    final name = await _readPdtName('composite', offset);
    final fields = await readAny();
    if (fields is! Map || fields.keys.any((key) => key is! String)) {
      throw FormatException(
        'GraphBinary composite PDT $name at offset $offset has fields that '
        'are not a Map with String keys: $fields',
      );
    }
    return readPdt(
      _pdtRegistry,
      CompositePdt(name, fields.cast<String, dynamic>()),
    );
  }

  Future<Object> _readPrimitivePdt() async {
    final offset = _offset;
    final name = await _readPdtName('primitive', offset);
    final value = await readAny();
    if (value is! String) {
      throw FormatException(
        'GraphBinary primitive PDT $name at offset $offset has a value that '
        'is not a String: $value',
      );
    }
    return readPdt(_pdtRegistry, PrimitivePdt(name, value));
  }

  Future<String> _readPdtName(String kind, int offset) async {
    final name = await readAny();
    if (name is! String || name.isEmpty) {
      throw FormatException(
        'GraphBinary $kind PDT at offset $offset has a name that is not a '
        'non-empty String: $name',
      );
    }
    return name;
  }

  // A UTC DateTime of the same instant when it holds the value exactly,
  // the offset dropped; a GDateTime otherwise.
  Future<dynamic> _readDateTime() async {
    final year = await readInt32();
    final month = await readUint8();
    final day = await readUint8();
    final nanoOfDay = await readInt64();
    final offsetSeconds = await readInt32();
    final GDateTime value;
    try {
      value = GDateTime(year, month, day, nanoOfDay, offsetSeconds);
    } on ArgumentError catch (e) {
      throw FormatException(
        'Invalid GraphBinary datetime: ${e.name} ${e.invalidValue} ${e.message}',
      );
    }
    if (nanoOfDay % 1000 != 0) return value;
    final days = _epochDay(year, month, day);
    // DateTime holds 100,000,000 days either side of the epoch.
    if (days.abs() > 100000001) return value;
    final micros =
        days * Duration.microsecondsPerDay +
        nanoOfDay ~/ 1000 -
        offsetSeconds * Duration.microsecondsPerSecond;
    if (micros.abs() > _maxDateTimeMicros) return value;
    return DateTime.fromMicrosecondsSinceEpoch(micros, isUtc: true);
  }

  static const int _maxDateTimeMicros = 8640000000000000000;

  // Days from 1970-01-01 to the given proleptic Gregorian date.
  static int _epochDay(int year, int month, int day) {
    final y = month <= 2 ? year - 1 : year;
    final era = (y >= 0 ? y : y - 399) ~/ 400;
    final yearOfEra = y - era * 400;
    final dayOfYear = (153 * ((month + 9) % 12) + 2) ~/ 5 + day - 1;
    final dayOfEra =
        yearOfEra * 365 + yearOfEra ~/ 4 - yearOfEra ~/ 100 + dayOfYear;
    return era * 146097 + dayOfEra - 719468;
  }

  Future<BigInt> _readBigInt() async {
    final bytes = await readBytes(await _readValueLength('BigInteger'));
    if (bytes.isEmpty) return BigInt.zero;
    BigInt value = BigInt.zero;
    for (final byte in bytes) {
      value = (value << 8) | BigInt.from(byte);
    }
    if ((bytes.first & 0x80) != 0) {
      value -= BigInt.one << (bytes.length * 8);
    }
    return value;
  }

  Future<GDecimal> _readBigDecimal() async {
    final scale = await readInt32();
    final unscaled = await _readBigInt();
    return GDecimal(scale, unscaled);
  }

  // A Duration when it holds the value exactly, a GDuration otherwise.
  Future<dynamic> _readDuration() async {
    final seconds = await readInt64();
    final nanos = await readInt32();
    final GDuration value;
    try {
      value = GDuration(seconds, nanos);
    } on ArgumentError catch (e) {
      throw FormatException(
        'Invalid GraphBinary duration: ${e.name} ${e.invalidValue} ${e.message}',
      );
    }
    if (nanos % 1000 != 0) return value;
    final micros =
        BigInt.from(seconds) * BigInt.from(Duration.microsecondsPerSecond) +
        BigInt.from(nanos ~/ 1000);
    if (!micros.isValidInt) return value;
    return Duration(microseconds: micros.toInt());
  }

  // GraphBinary encodes char as 1 to 4 UTF-8 bytes; the lead byte gives the
  // length, as Java's CharSerializer reads it.
  Future<GChar> _readChar() async {
    final lead = await readUint8();
    final length = lead < 0x80
        ? 1
        : (lead & 0xF8) == 0xF0
        ? 4
        : (lead & 0xF0) == 0xE0
        ? 3
        : (lead & 0xE0) == 0xC0
        ? 2
        : 0;
    if (length == 0) {
      throw FormatException(
        'Invalid UTF-8 lead byte in GraphBinary char: 0x${lead.toRadixString(16)}',
      );
    }
    final bytes = <int>[lead, ...await readBytes(length - 1)];
    final String text;
    try {
      text = utf8.decode(bytes);
    } on FormatException {
      throw FormatException(
        'Invalid UTF-8 sequence in GraphBinary char: '
        '${bytes.map((b) => b.toRadixString(16).padLeft(2, '0')).join(' ')}',
      );
    }
    return GChar(text.runes.single);
  }

  // The enum value whose gremlinName is the name read; an unknown name is a
  // FormatException.
  Future<GremlinEnum> _readEnum(DataType type) async {
    final name = await readAny();
    final List<GremlinEnum> values = switch (type) {
      DataType.direction => Direction.values,
      DataType.merge => Merge.values,
      DataType.t => T.values,
      DataType.gType => GType.values,
      _ => throw FormatException('Unsupported GraphBinary enum type: $type'),
    };
    for (final value in values) {
      if (value.gremlinName == name) return value;
    }
    throw FormatException('Unknown GraphBinary $type value: $name');
  }

  /// Every label of a vertex or an edge, in wire order; an empty list is a
  /// zero-label element.
  List<String> _labels(List<dynamic> labels) => [
    for (final label in labels) label.toString(),
  ];

  /// The key of a vertex property: the first of its labels, as Java reads it.
  String _firstLabel(List<dynamic> labels) {
    if (labels.isEmpty) {
      throw const FormatException('A vertex property has no label');
    }
    return labels.first.toString();
  }

  List<Property> _asProperties(dynamic value) {
    if (value == null) return const [];
    if (value is List) {
      return value.whereType<Property>().toList();
    }
    if (value is Map) {
      return value.entries
          .map((entry) => Property(entry.key.toString(), entry.value))
          .toList();
    }
    return const [];
  }

  List<dynamic> _asElementProperties(dynamic value) {
    if (value == null) return const [];
    if (value is List) {
      return value.whereType<Element>().toList();
    }
    return _asProperties(value);
  }

  // Fails when reading [count] more bytes would take the current top-level
  // result past maxTopLevelValueBytes.
  void _checkResultSize(int count) {
    final start = _resultStart;
    if (start != null &&
        _offset + count - start > _limits.maxTopLevelValueBytes) {
      throw _limitError(
        'maxTopLevelValueBytes',
        _limits.maxTopLevelValueBytes,
        'result size',
        _offset + count - start,
        _offset,
      );
    }
  }

  // Waits until [count] more bytes are queued, after checking that reading
  // them keeps the current top-level result within maxTopLevelValueBytes.
  Future<void> _require(int count) async {
    _checkResultSize(count);
    if (_queue.length >= count) return;
    if (!await _source.fill(count)) {
      throw FormatException('Unexpected end of GraphBinary buffer at $_offset');
    }
  }
}
