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

import 'dart:convert';
import 'dart:typed_data';

import 'package:uuid/uuid_value.dart';

import '../../../driver/read_limits.dart';
import '../../../driver/response_error.dart';
import '../../../process/traversal.dart';
import '../../../structure/graph.dart';
import 'data_type.dart';

class GraphBinaryReader {
  static const String _mimeType = 'application/vnd.graphbinary-v4.0';
  static const int _version = 0x84;
  static const Object _endOfStream = Object();

  /// The bounds every read checks before it reads, allocates or iterates.
  final GraphBinaryReadLimits limits;

  GraphBinaryReader([this.limits = const GraphBinaryReadLimits()]);

  String get mimeType => _mimeType;

  /// Decodes a single fully-qualified value previously encoded by
  /// [GraphBinaryWriter.encodeValue].
  dynamic decodeValue(Uint8List bytes) =>
      _GraphBinaryValueReader(bytes, limits).readAny();

  Future<Map<String, dynamic>> readResponse(Uint8List bytes) async =>
      decodeResponse(bytes);

  /// Decodes a whole response body, synchronously.
  ///
  /// [limits].maxDecodedValues counts the values of the whole response, a
  /// result with bulk b counting b, unless [perResult] is true; then it
  /// counts the values of each result, its bulk not multiplying them.
  /// Throws a [FormatException] when the bytes cannot be decoded or go past
  /// one of [limits].
  Map<String, dynamic> decodeResponse(
    Uint8List bytes, {
    bool perResult = false,
  }) {
    if (bytes.isEmpty) {
      throw ArgumentError('GraphBinary response is empty.');
    }

    final reader = _GraphBinaryValueReader(bytes, limits);
    final version = reader.readUint8();
    if (version != _version) {
      throw FormatException(
        'Unsupported GraphBinary version: 0x${version.toRadixString(16)}',
      );
    }

    final bulked = reader.readUint8() == 0x01;
    final data = <dynamic>[];
    while (!reader.atEndMarker()) {
      reader.startResult(perResult);
      final value = reader.readAny();

      if (bulked) {
        final bulk = reader.readResponseBulk();
        if (!perResult) reader.countCopies(bulk - 1);
        data.add({'v': value, 'bulk': bulk});
      } else {
        data.add(value);
      }
      reader.endResult();
    }
    if (!identical(reader.readAny(), _endOfStream)) {
      throw const FormatException('Expected the GraphBinary end marker');
    }

    final status = _readStatus(reader);
    return {
      'status': status,
      'result': {'data': data, 'bulked': bulked},
    };
  }

  Stream<dynamic> readResponseStream(Stream<Uint8List> source) async* {
    final chunks = <int>[];
    await for (final chunk in source) {
      chunks.addAll(chunk);
    }
    yield* Stream.fromIterable(
      results(decodeResponse(Uint8List.fromList(chunks), perResult: true)),
    );
  }

  /// The results of a decoded [response], each with its bulk as a
  /// [Traverser] when the response is bulked. Throws a [ResponseException]
  /// when the response's status is a failure.
  Iterable<dynamic> results(Map<String, dynamic> response) {
    ResponseException.throwIfFailed(
      response['status'] as Map<String, dynamic>?,
    );
    final result = response['result'] as Map<String, dynamic>;
    final data = result['data'] as List;
    if (result['bulked'] == true) {
      return [
        for (final item in data.cast<Map>())
          Traverser(item['v'], item['bulk'] as int? ?? 1),
      ];
    }
    return data;
  }

  Map<String, dynamic> _readStatus(_GraphBinaryValueReader reader) {
    final code = reader.readInt32();
    final message = reader.readNullableBareString();
    final exception = reader.readNullableBareString();
    return {'code': code, 'message': message, 'exception': exception};
  }
}

class _GraphBinaryValueReader {
  static const int _bulkFlag = 0x02;

  final Uint8List _bytes;
  final ByteData _data;
  final GraphBinaryReadLimits _limits;
  int _offset = 0;

  // Collections, maps and elements being read, the current one included.
  int _depth = 0;

  // Values decoded so far: in the response, or in the current result.
  int _decoded = 0;

  // Where the top-level result being read starts, or null outside one.
  int? _resultStart;

  _GraphBinaryValueReader(this._bytes, this._limits)
    : _data = ByteData.sublistView(_bytes);

  /// Whether the next value is the end marker that follows the results.
  bool atEndMarker() {
    _require(1);
    return _bytes[_offset] == DataType.marker.code;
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
  int readResponseBulk() {
    final offset = _offset;
    final bulk = _readAnyValue(false);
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

  int readUint8() {
    _require(1);
    return _bytes[_offset++];
  }

  int readInt8() {
    _require(1);
    return _data.getInt8(_offset++);
  }

  int readInt16() {
    _require(2);
    final value = _data.getInt16(_offset, Endian.big);
    _offset += 2;
    return value;
  }

  int readInt32() {
    _require(4);
    final value = _data.getInt32(_offset, Endian.big);
    _offset += 4;
    return value;
  }

  int readInt64() {
    final value = readBigInt64();
    return value.toInt();
  }

  BigInt readBigInt64() {
    _require(8);
    BigInt value = BigInt.zero;
    for (var i = 0; i < 8; i++) {
      value = (value << 8) | BigInt.from(_bytes[_offset + i]);
    }
    _offset += 8;
    if ((_bytes[_offset - 8] & 0x80) != 0) {
      value -= BigInt.one << 64;
    }
    return value;
  }

  double readFloat32() {
    _require(4);
    final value = _data.getFloat32(_offset, Endian.big);
    _offset += 4;
    return value;
  }

  double readFloat64() {
    _require(8);
    final value = _data.getFloat64(_offset, Endian.big);
    _offset += 8;
    return value;
  }

  Uint8List readBytes(int length) {
    if (length < 0) {
      throw FormatException('Negative byte length: $length at offset $_offset');
    }
    _require(length);
    final value = Uint8List.sublistView(_bytes, _offset, _offset + length);
    _offset += length;
    return value;
  }

  dynamic readAny() => _readAnyValue(true);

  // Reads a fully qualified value; with [counted], the value counts against
  // maxDecodedValues, checked before it is decoded. The end marker is not a
  // value.
  dynamic _readAnyValue(bool counted) {
    final position = _offset;
    final typeCode = readUint8();
    final type = DataType.fromCode(typeCode);
    if (type == null) {
      throw FormatException(
        'Unknown GraphBinary type 0x${typeCode.toRadixString(16)} at $position',
      );
    }
    if (counted && type != DataType.marker) countCopies(1);

    final valueFlag = readUint8();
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

  String? readNullableBareString() {
    final flag = readUint8();
    if (flag == 0x01) return null;
    if (flag != 0x00) {
      throw FormatException(
        'Unexpected nullable string flag 0x${flag.toRadixString(16)}',
      );
    }
    return _readString();
  }

  dynamic _readValue(DataType type, int valueFlag) {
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
        return _nested(() => _readNested(type, valueFlag));
      default:
        return _readScalar(type);
    }
  }

  // Reads the members of a collection, map or element one level deeper,
  // failing before the first member once maxNestingDepth is reached.
  T _nested<T>(T Function() read) {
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
      return read();
    } finally {
      _depth--;
    }
  }

  dynamic _readNested(DataType type, int valueFlag) {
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
      default:
        throw FormatException('Unsupported GraphBinary type: $type');
    }
  }

  dynamic _readScalar(DataType type) {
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
        return readBytes(_readValueLength('Binary'));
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
      case DataType.marker:
        final marker = readUint8();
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

  String _readString() {
    final bytes = readBytes(_readValueLength('String'));
    return utf8.decode(bytes);
  }

  // Reads the byte length of a String, BigInteger or Binary value and checks
  // it against maxValueLength before any of its bytes are read.
  int _readValueLength(String what) {
    final offset = _offset;
    final length = readInt32();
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
  int _readCount(String what) {
    final offset = _offset;
    final count = readInt32();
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
  int _readBulk() {
    final offset = _offset;
    final bulk = readInt64();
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

  bool _readBoolean() {
    final value = readUint8();
    if (value != 0x00 && value != 0x01) {
      throw FormatException('Unexpected boolean value: $value');
    }
    return value == 0x01;
  }

  List<dynamic> _readList(bool bulked) {
    final length = _readCount('List');
    final values = <dynamic>[];
    var expanded = 0;
    for (var i = 0; i < length; i++) {
      final value = readAny();
      if (bulked) {
        final offset = _offset;
        final bulk = _readBulk();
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

  Set<dynamic> _readSet(bool bulked) {
    final length = _readCount('Set');
    final values = <dynamic>{};
    var expanded = 0;
    for (var i = 0; i < length; i++) {
      final value = readAny();
      if (bulked) {
        final offset = _offset;
        expanded = _expand(expanded, _readBulk(), offset);
      }
      values.add(value);
    }
    return values;
  }

  Map<dynamic, dynamic> _readMap() {
    final length = _readCount('Map');
    final values = <dynamic, dynamic>{};
    for (var i = 0; i < length; i++) {
      final key = readAny();
      values[key] = readAny();
    }
    return values;
  }

  List<Traverser<dynamic>> _readBulkSet() {
    final length = _readCount('BulkSet');
    final values = <Traverser<dynamic>>[];
    for (var i = 0; i < length; i++) {
      values.add(Traverser(readAny(), _readBulk()));
    }
    return values;
  }

  UuidValue _readUuid() {
    final bytes = readBytes(16);
    String hex(int start, int end) => bytes
        .sublist(start, end)
        .map((b) => b.toRadixString(16).padLeft(2, '0'))
        .join();
    return UuidValue.fromString(
      '${hex(0, 4)}-${hex(4, 6)}-${hex(6, 8)}-${hex(8, 10)}-${hex(10, 16)}',
    );
  }

  Vertex _readVertex() {
    final id = readAny();
    final labels = _labels(_readList(false));
    final properties = _asElementProperties(readAny());
    return Vertex(id, labels: labels, properties: properties);
  }

  Edge _readEdge() {
    final id = readAny();
    final labels = _labels(_readList(false));
    final inVId = readAny();
    final inVLabels = _labels(_readList(false));
    final outVId = readAny();
    final outVLabels = _labels(_readList(false));
    readAny();
    final properties = _asProperties(readAny());
    return Edge(
      id,
      Vertex(outVId, labels: outVLabels),
      Vertex(inVId, labels: inVLabels),
      labels: labels,
      properties: properties,
    );
  }

  VertexProperty _readVertexProperty() {
    final id = readAny();
    final key = _firstLabel(_readList(false));
    final value = readAny();
    readAny();
    final properties = _asProperties(readAny());
    return VertexProperty(id, key, value, properties: properties);
  }

  Graph _readGraph() {
    final vertexCount = _readCount('Graph vertex');

    final vertices = <Vertex>[];
    final verticesById = <dynamic, Vertex>{};
    for (var i = 0; i < vertexCount; i++) {
      final id = readAny();
      final labels = _labels(_readList(false));
      final propertyCount = _readCount('Graph vertex property');
      final properties = <VertexProperty>[];
      for (var j = 0; j < propertyCount; j++) {
        properties.add(_readGraphVertexProperty());
      }
      final vertex = Vertex(id, labels: labels, properties: properties);
      vertices.add(vertex);
      verticesById[id] = vertex;
    }

    final edgeCount = _readCount('Graph edge');
    final edges = <Edge>[];
    for (var i = 0; i < edgeCount; i++) {
      final id = readAny();
      final labels = _labels(_readList(false));
      final inVId = readAny();
      readAny();
      final outVId = readAny();
      readAny();
      readAny();
      final properties = _asProperties(_readList(false));
      final inV = verticesById[inVId];
      final outV = verticesById[outVId];
      if (inV == null || outV == null) {
        throw FormatException('Graph edge $id references an unknown vertex');
      }
      edges.add(Edge(id, outV, inV, labels: labels, properties: properties));
    }
    return Graph(vertices, edges);
  }

  VertexProperty _readGraphVertexProperty() {
    final id = readAny();
    final key = _firstLabel(_readList(false));
    final value = readAny();
    readAny();
    final properties = _asProperties(_readList(false));
    return VertexProperty(id, key, value, properties: properties);
  }

  Property _readProperty() {
    final key = _readString();
    final value = readAny();
    readAny();
    return Property(key, value);
  }

  Path _readPath() {
    final labelsValue = readAny();
    final objectsValue = readAny();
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

  Tree _readTree() {
    final length = _readCount('Tree');
    final tree = Tree();
    for (var i = 0; i < length; i++) {
      tree[readAny()] = _nested(_readTree);
    }
    return tree;
  }

  // A UTC DateTime of the same instant when it holds the value exactly,
  // the offset dropped; a GDateTime otherwise.
  dynamic _readDateTime() {
    final year = readInt32();
    final month = readUint8();
    final day = readUint8();
    final nanoOfDay = readInt64();
    final offsetSeconds = readInt32();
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

  BigInt _readBigInt() {
    final bytes = readBytes(_readValueLength('BigInteger'));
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

  GDecimal _readBigDecimal() {
    final scale = readInt32();
    final unscaled = _readBigInt();
    return GDecimal(scale, unscaled);
  }

  // A Duration when it holds the value exactly, a GDuration otherwise.
  dynamic _readDuration() {
    final seconds = readInt64();
    final nanos = readInt32();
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
  GChar _readChar() {
    final lead = readUint8();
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
    final bytes = <int>[lead, ...readBytes(length - 1)];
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
  GremlinEnum _readEnum(DataType type) {
    final name = readAny();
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

  // Checks that [count] more bytes are there, after checking that reading
  // them keeps the current top-level result within maxTopLevelValueBytes.
  void _require(int count) {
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
    if (_offset + count > _bytes.length) {
      throw FormatException('Unexpected end of GraphBinary buffer at $_offset');
    }
  }
}
