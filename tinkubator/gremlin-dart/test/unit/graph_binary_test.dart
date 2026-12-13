// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0

import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:gremlin_dart/driver/client.dart';
import 'package:gremlin_dart/driver/request_message.dart';
import 'package:gremlin_dart/process/traversal.dart';
import 'package:gremlin_dart/structure/graph.dart';
import 'package:gremlin_dart/driver/response_error.dart';
import 'package:gremlin_dart/structure/io/graph_binary/data_type.dart';
import 'package:gremlin_dart/structure/io/graph_binary/graph_binary_reader.dart';
import 'package:gremlin_dart/structure/io/graph_binary/graph_binary_writer.dart';
import 'package:test/test.dart';
import 'package:uuid/uuid_value.dart';

void main() {
  group('GraphBinary v4', () {
    test('writer encodes a request as binary GraphBinary v4', () {
      final message = RequestMessage.build('g.V().has("name",x)')
          .addG('g')
          .addTransactionId('tx-123')
          .addTimeoutMillis(1234)
          .addBatchSize(64)
          .addBulkResults(false)
          .addField('materializeProperties', 'tokens')
          .create();

      final bytes = GraphBinaryWriter().writeRequest(message);
      expect(bytes.first, 0x84);
      expect(utf8.decode(bytes, allowMalformed: true), isNot(startsWith('{')));

      final reader = _TestReader(bytes);
      expect(reader.readUint8(), 0x84);
      final fields = reader.readBareMap();
      final gremlin = reader.readBareString();

      expect(gremlin, 'g.V().has("name",x)');
      expect(fields['language'], 'gremlin-lang');
      expect(fields['g'], 'g');
      expect(fields['transactionId'], 'tx-123');
      expect(fields['timeoutMillis'], 1234);
      expect(fields.containsKey('evaluationTimeout'), isFalse);
      expect(fields['batchSize'], 64);
      expect(fields['bulkResults'], false);
      expect(fields['materializeProperties'], 'tokens');
    });

    test('writer encodes parameters as a Gremlin map literal string', () {
      final message = RequestMessage.build(
        'g.inject(x)',
      ).addParameter('x', 1).addParameter('name', 'marko').create();

      final bytes = GraphBinaryWriter().writeRequest(message);
      final reader = _TestReader(bytes);
      reader.readUint8();
      final fields = reader.readBareMap();

      expect(fields['parameters'], "['x':1,'name':'marko']");
      expect(fields.containsKey('bindings'), isFalse);
    });

    test('writer encodes typed GraphBinary map values', () {
      final uuid = UuidValue.fromString('00112233-4455-6677-8899-aabbccddeeff');
      final when = DateTime.utc(2024, 6, 1, 12, 34, 56, 789, 123);
      final bytes = GraphBinaryWriter().encodeValue({
        'uuidValue': uuid,
        'durationValue': const Duration(milliseconds: -500),
        'bigIntValue': BigInt.parse('-9223372036854775809'),
        'decimalValue': GDecimal(2, BigInt.from(12345)),
        'when': when,
        'bytes': Uint8List.fromList([1, 2, 3]),
      });

      final reader = _TestReader(bytes);
      final bindings = reader.readAny() as Map;

      expect(bindings['uuidValue'], uuid);
      expect(bindings['durationValue'], const Duration(milliseconds: -500));
      expect(bindings['bigIntValue'], BigInt.parse('-9223372036854775809'));
      final decimal = bindings['decimalValue'] as GDecimal;
      expect(decimal.scale, 2);
      expect(decimal.unscaled, BigInt.from(12345));
      expect(bindings['when'], when);
      expect(bindings['bytes'], Uint8List.fromList([1, 2, 3]));
    });

    test(
      'reader decodes primitive and collection values from a response',
      () async {
        final response = _response([
          _string('marko'),
          _int32(29),
          _int64(3000000000),
          _double(3.14),
          _boolean(true),
          _nullValue(),
          _list([_string('a'), _int32(1)]),
          _map({_string('name'): _string('lop'), _string('age'): _int32(5)}),
        ]);

        final decoded = await GraphBinaryReader().readResponse(response);
        final data = decoded['result']['data'] as List;

        expect(data[0], 'marko');
        expect(data[1], 29);
        expect(data[2], 3000000000);
        expect(data[3], closeTo(3.14, 0.0000001));
        expect(data[4], true);
        expect(data[5], isNull);
        expect(data[6], ['a', 1]);
        expect(data[7], {'name': 'lop', 'age': 5});
      },
    );

    test('reader decodes ordered map value flag', () async {
      final response = _response([
        _map({_string('name'): _string('marko')}, ordered: true),
      ]);

      final decoded = await GraphBinaryReader().readResponse(response);
      final data = decoded['result']['data'] as List;

      expect(data.single, {'name': 'marko'});
    });

    test('reader decodes vertex values from a response', () async {
      final response = _response([_vertex(1, 'person')]);

      final decoded = await GraphBinaryReader().readResponse(response);
      final vertex = (decoded['result']['data'] as List).single as Vertex;

      expect(vertex.id, 1);
      expect(vertex.label, 'person');
    });

    test('reader decodes extended scalar GraphBinary values', () async {
      final uuid = UuidValue.fromString('00112233-4455-6677-8899-aabbccddeeff');
      final timestamp = DateTime.utc(2024, 6, 1, 12, 34, 56, 789, 123);
      final response = _response([
        _uuid(uuid),
        _binary([1, 2, 3]),
        _bigInt(BigInt.parse('-9223372036854775809')),
        _bigDecimal(2, BigInt.from(12345)),
        _duration(const Duration(milliseconds: -500)),
        _dateTime(timestamp),
      ]);

      final decoded = await GraphBinaryReader().readResponse(response);
      final data = decoded['result']['data'] as List;

      expect(data[0], uuid);
      expect(data[1], Uint8List.fromList([1, 2, 3]));
      expect(data[2], BigInt.parse('-9223372036854775809'));
      final decimal = data[3] as GDecimal;
      expect(decimal.scale, 2);
      expect(decimal.unscaled, BigInt.from(12345));
      expect(data[4], const Duration(milliseconds: -500));
      expect(data[5], timestamp);
    });

    test(
      'streamed response surfaces an error status sent after HTTP 200',
      () async {
        // Errors raised while a traversal is iterated arrive in the trailing
        // status of an otherwise successful response; they must not be dropped.
        final response = _response(
          [_string('marko')],
          statusCode: 500,
          statusMessage: 'Not a legal range: [2, 1]',
          exception: 'ServerErrorException',
        );

        await expectLater(
          GraphBinaryReader()
              .readResponseStream(Stream.value(response))
              .toList(),
          throwsA(
            isA<ResponseError>()
                .having((e) => e.statusCode, 'statusCode', 500)
                .having(
                  (e) => e.serverMessage,
                  'serverMessage',
                  'Not a legal range: [2, 1]',
                ),
          ),
        );
      },
    );

    test('reader decodes bulked responses into traversers', () async {
      final response = _response([
        _string('marko'),
        _int64(2),
        _int32(29),
        _int64(3),
      ], bulked: true);

      final decoded = await GraphBinaryReader()
          .readResponseStream(Stream.value(response))
          .toList();

      expect(decoded, hasLength(2));
      expect(decoded[0], isA<Traverser<dynamic>>());
      expect((decoded[0] as Traverser).object, 'marko');
      expect((decoded[0] as Traverser).bulk, 2);
      expect((decoded[1] as Traverser).object, 29);
      expect((decoded[1] as Traverser).bulk, 3);
    });

    test('writer and reader round-trip recursive Tree values', () {
      final tree = Tree({
        'marko': Tree({
          'josh': Tree({'lop': Tree()}),
        }),
      });

      final bytes = GraphBinaryWriter().encodeValue(tree);
      expect(bytes[0], DataType.tree.code);

      final decoded = GraphBinaryReader().decodeValue(bytes) as Tree;
      expect(decoded['marko'], isA<Tree>());
      expect(decoded['marko']!['josh']!['lop'], isA<Tree>());
      expect(decoded['marko']!['josh']!['lop'], isEmpty);
    });

    test('writer and reader round-trip Graph values', () {
      final marko = Vertex(1, 'person', [VertexProperty(11, 'name', 'marko')]);
      final vadas = Vertex(2, 'person');
      final graph = Graph(
        [marko, vadas],
        [
          Edge(7, marko, 'knows', vadas, [const Property('weight', 0.5)]),
        ],
      );

      final bytes = GraphBinaryWriter().encodeValue(graph);
      expect(bytes[0], DataType.graph.code);

      final decoded = GraphBinaryReader().decodeValue(bytes) as Graph;
      expect(decoded.vertices, hasLength(2));
      expect(decoded.vertices.first.properties.single, isA<VertexProperty>());
      expect(decoded.edges, hasLength(1));
      expect(decoded.edges.single.outV, decoded.vertices[0]);
      expect(decoded.edges.single.inV, decoded.vertices[1]);
      expect(decoded.edges.single.properties, [const Property('weight', 0.5)]);
    });

    test('writer and reader round-trip token enum values', () {
      final tokens = <GremlinEnum, DataType>{
        T.id: DataType.t,
        Direction.out: DataType.direction,
        Merge.onCreate: DataType.merge,
        GType.int: DataType.gType,
      };
      for (final MapEntry(key: token, value: type) in tokens.entries) {
        final bytes = GraphBinaryWriter().encodeValue(token);
        expect(bytes.sublist(0, 2), [type.code, 0x00], reason: '$token');
        final decoded = GraphBinaryReader().decodeValue(bytes);
        expect(decoded == token, isTrue, reason: '$token');
        expect(identical(decoded, token), isTrue, reason: '$token');
      }
    });

    test('writer sends a Direction alias as the constant it names', () {
      expect(
        GraphBinaryWriter().encodeValue(Direction.from),
        GraphBinaryWriter().encodeValue(Direction.out),
      );
      expect(
        GraphBinaryReader().decodeValue(
          GraphBinaryWriter().encodeValue(Direction.to),
        ),
        same(Direction.in_),
      );
    });

    test('reader rejects an unknown enum name', () {
      // A Direction named 'UP'.
      final unknown = Uint8List.fromList([
        DataType.direction.code, 0x00, //
        DataType.string.code, 0x00, 0x00, 0x00, 0x00, 0x02, 0x55, 0x50,
      ]);
      expect(
        () => GraphBinaryReader().decodeValue(unknown),
        throwsFormatException,
      );
    });

    test('reader decodes a full response envelope', () async {
      final response = _response(
        [_string('ok')],
        statusCode: 206,
        statusMessage: 'partial',
        exception: 'x',
      );

      final decoded = await GraphBinaryReader().readResponse(response);

      expect(decoded['result']['bulked'], false);
      expect(decoded['result']['data'], ['ok']);
      expect(decoded['status'], {
        'code': 206,
        'message': 'partial',
        'exception': 'x',
      });
    });
  });

  // -------------------------------------------------------------------------
  // GraphBinary reader error handling
  // -------------------------------------------------------------------------
  group('GraphBinary reader error handling', () {
    final reader = GraphBinaryReader();

    test('readResponse throws ArgumentError on empty bytes', () async {
      await expectLater(
        reader.readResponse(Uint8List(0)),
        throwsA(isA<ArgumentError>()),
      );
    });

    test('readResponse throws FormatException on wrong version byte', () async {
      await expectLater(
        reader.readResponse(Uint8List.fromList([0x01])),
        throwsA(isA<FormatException>()),
      );
    });

    test('decodeValue returns null when value flag is 0x01', () {
      // type = string (0x03), value flag = 0x01 (null)
      final bytes = Uint8List.fromList([0x03, 0x01]);
      expect(reader.decodeValue(bytes), isNull);
    });

    test('decodeValue throws FormatException for unknown type code', () {
      // 0x70 is not a registered DataType
      final bytes = Uint8List.fromList([0x70, 0x00]);
      expect(() => reader.decodeValue(bytes), throwsA(isA<FormatException>()));
    });
  });

  // -------------------------------------------------------------------------
  // GraphBinary char error handling
  // -------------------------------------------------------------------------
  group('GraphBinary char error handling', () {
    final reader = GraphBinaryReader();

    test(
      'decodeValue throws FormatException for code point above U+10FFFF',
      () {
        // type=char (0x80), flag=0x00, code_point=0x00200000 (> U+10FFFF)
        final bytes = Uint8List.fromList([0x80, 0x00, 0x00, 0x20, 0x00, 0x00]);
        expect(
          () => reader.decodeValue(bytes),
          throwsA(isA<FormatException>()),
        );
      },
    );

    test('decodeValue throws FormatException for negative code point', () {
      // type=char (0x80), flag=0x00, code_point=0xFFFFFFFF (signed int32 -1)
      final bytes = Uint8List.fromList([0x80, 0x00, 0xFF, 0xFF, 0xFF, 0xFF]);
      expect(() => reader.decodeValue(bytes), throwsA(isA<FormatException>()));
    });
  });

  // -------------------------------------------------------------------------
  // Request parameters and option names
  // -------------------------------------------------------------------------
  group('Request parameters', () {
    test('parameters argument wins over RequestOptions.parameters', () {
      final message = buildRequestMessage(
        'g.V(x)',
        'g',
        parameters: {'x': 3},
        requestOptions: const RequestOptions(parameters: {'x': 1, 'y': 2}),
      );

      final bytes = GraphBinaryWriter().writeRequest(message);
      final text = utf8.decode(bytes, allowMalformed: true);
      expect(text, contains("['x':3,'y':2]"));
      final reader = _TestReader(bytes);
      reader.readUint8();
      expect(reader.readBareMap()['parameters'], "['x':3,'y':2]");
    });

    test('each removed request name is an analyzer error', () async {
      const fixture = 'test/fixtures/removed_api_r1.dart';
      final lines = File(fixture).readAsLinesSync();
      final expected = <int>[
        for (var i = 0; i < lines.length; i++)
          if (lines[i].endsWith('// removed')) i + 1,
      ];
      expect(expected, hasLength(8));

      final result = await Process.run(Platform.resolvedExecutable, [
        'analyze',
        '--format=machine',
        fixture,
      ]);
      final errorLines = [
        for (final line in '${result.stdout}${result.stderr}'.split('\n'))
          if (line.startsWith('ERROR|')) int.parse(line.split('|')[4]),
      ]..sort();
      expect(errorLines, expected, reason: '${result.stdout}${result.stderr}');
    }, timeout: const Timeout(Duration(minutes: 5)));
  });
}

Uint8List _response(
  List<Uint8List> values, {
  int statusCode = 200,
  String? statusMessage = 'OK',
  String? exception,
  bool bulked = false,
}) {
  final b = _Bytes();
  b.u8(0x84);
  b.u8(bulked ? 0x01 : 0x00);
  for (final value in values) {
    b.bytes(value);
  }
  b.u8(DataType.marker.code);
  b.u8(0x00);
  b.u8(0x00);
  b.i32(statusCode);
  b.nullableBareString(statusMessage);
  b.nullableBareString(exception);
  return b.done();
}

Uint8List _string(String value) {
  final b = _Bytes()..header(DataType.string);
  b.bareString(value);
  return b.done();
}

Uint8List _int32(int value) {
  final b = _Bytes()..header(DataType.int_);
  b.i32(value);
  return b.done();
}

Uint8List _int64(int value) {
  final b = _Bytes()..header(DataType.long);
  b.i64(value);
  return b.done();
}

Uint8List _double(double value) {
  final b = _Bytes()..header(DataType.double_);
  b.f64(value);
  return b.done();
}

Uint8List _boolean(bool value) {
  final b = _Bytes()..header(DataType.boolean);
  b.u8(value ? 1 : 0);
  return b.done();
}

Uint8List _uuid(UuidValue value) {
  final b = _Bytes()..header(DataType.uuid);
  b.bytes(value.toBytes(validate: true));
  return b.done();
}

Uint8List _binary(List<int> value) {
  final b = _Bytes()..header(DataType.binary);
  b.i32(value.length);
  b.bytes(Uint8List.fromList(value));
  return b.done();
}

Uint8List _bigInt(BigInt value) {
  final b = _Bytes()..header(DataType.bigInt);
  final encoded = _bigIntBytes(value);
  b.i32(encoded.length);
  b.bytes(encoded);
  return b.done();
}

Uint8List _bigDecimal(int scale, BigInt unscaled) {
  final b = _Bytes()..header(DataType.bigDecimal);
  b.i32(scale);
  final encoded = _bigIntBytes(unscaled);
  b.i32(encoded.length);
  b.bytes(encoded);
  return b.done();
}

Uint8List _duration(Duration value) {
  final b = _Bytes()..header(DataType.duration);
  final totalNanos = BigInt.from(value.inMicroseconds) * BigInt.from(1000);
  final nanosPerSecond = BigInt.from(1000000000);
  var seconds = totalNanos ~/ nanosPerSecond;
  var nanos = totalNanos.remainder(nanosPerSecond);
  if (nanos.isNegative) {
    seconds -= BigInt.one;
    nanos += nanosPerSecond;
  }
  b.i64Big(seconds);
  b.i32(nanos.toInt());
  return b.done();
}

Uint8List _dateTime(DateTime value) {
  final b = _Bytes()..header(DataType.dateTime);
  final utc = value.toUtc();
  final nanos =
      BigInt.from(utc.hour * 3600 + utc.minute * 60 + utc.second) *
          BigInt.from(1000000000) +
      BigInt.from(utc.millisecond * 1000000 + utc.microsecond * 1000);
  b.i32(utc.year);
  b.u8(utc.month);
  b.u8(utc.day);
  b.i64Big(nanos);
  b.i32(0);
  return b.done();
}

Uint8List _nullValue() =>
    Uint8List.fromList([DataType.unspecifiedNull.code, 0x01]);

Uint8List _list(List<Uint8List> values, {bool fullyQualified = true}) {
  final b = _Bytes();
  if (fullyQualified) b.header(DataType.list);
  b.i32(values.length);
  values.forEach(b.bytes);
  return b.done();
}

Uint8List _map(Map<Uint8List, Uint8List> values, {bool ordered = false}) {
  final b = _Bytes()..header(DataType.map, flag: ordered ? 0x02 : 0x00);
  b.i32(values.length);
  for (final entry in values.entries) {
    b.bytes(entry.key);
    b.bytes(entry.value);
  }
  return b.done();
}

Uint8List _vertex(int id, String label) {
  final b = _Bytes()..header(DataType.vertex);
  b.bytes(_int32(id));
  b.bytes(_list([_string(label)], fullyQualified: false));
  b.bytes(_list(const []));
  return b.done();
}

Uint8List _bigIntBytes(BigInt value) {
  if (value == BigInt.zero) return Uint8List.fromList([0x00]);
  if (value > BigInt.zero) {
    final bytes = <int>[];
    var v = value;
    while (v > BigInt.zero) {
      bytes.add((v & BigInt.from(0xff)).toInt());
      v >>= 8;
    }
    final result = bytes.reversed.toList();
    if ((result.first & 0x80) != 0) result.insert(0, 0x00);
    return Uint8List.fromList(result);
  }

  int byteCount = 1;
  var limit = BigInt.from(0x80);
  while (-value > limit) {
    byteCount++;
    limit <<= 8;
  }

  var twos = (BigInt.one << (byteCount * 8)) + value;
  final bytes = <int>[];
  for (var i = 0; i < byteCount; i++) {
    bytes.add((twos & BigInt.from(0xff)).toInt());
    twos >>= 8;
  }
  return Uint8List.fromList(bytes.reversed.toList());
}

class _Bytes {
  final BytesBuilder _builder = BytesBuilder(copy: false);

  void header(DataType type, {int flag = 0x00}) {
    u8(type.code);
    u8(flag);
  }

  void u8(int value) => _builder.addByte(value & 0xff);

  void i32(int value) {
    final data = ByteData(4)..setInt32(0, value, Endian.big);
    _builder.add(data.buffer.asUint8List());
  }

  void i64(int value) {
    final data = ByteData(8)..setInt64(0, value, Endian.big);
    _builder.add(data.buffer.asUint8List());
  }

  void i64Big(BigInt value) {
    var unsigned = value;
    if (value.isNegative) unsigned += BigInt.one << 64;
    final bytes = Uint8List(8);
    for (var i = 7; i >= 0; i--) {
      bytes[i] = (unsigned & BigInt.from(0xff)).toInt();
      unsigned >>= 8;
    }
    _builder.add(bytes);
  }

  void f64(double value) {
    final data = ByteData(8)..setFloat64(0, value, Endian.big);
    _builder.add(data.buffer.asUint8List());
  }

  void bareString(String value) {
    final encoded = utf8.encode(value);
    i32(encoded.length);
    _builder.add(encoded);
  }

  void nullableBareString(String? value) {
    if (value == null) {
      u8(0x01);
    } else {
      u8(0x00);
      bareString(value);
    }
  }

  void bytes(Uint8List value) => _builder.add(value);

  Uint8List done() => _builder.takeBytes();
}

class _TestReader {
  final Uint8List bytes;
  late final ByteData data = ByteData.sublistView(bytes);
  int offset = 0;

  _TestReader(this.bytes);

  int readUint8() => bytes[offset++];

  int readInt32() {
    final value = data.getInt32(offset, Endian.big);
    offset += 4;
    return value;
  }

  int readInt64() {
    final value = data.getInt64(offset, Endian.big);
    offset += 8;
    return value;
  }

  double readFloat64() {
    final value = data.getFloat64(offset, Endian.big);
    offset += 8;
    return value;
  }

  Uint8List readBytes(int length) {
    final value = Uint8List.sublistView(bytes, offset, offset + length);
    offset += length;
    return value;
  }

  String readBareString() {
    final length = readInt32();
    return utf8.decode(readBytes(length));
  }

  Map<dynamic, dynamic> readBareMap() {
    final length = readInt32();
    final map = <dynamic, dynamic>{};
    for (var i = 0; i < length; i++) {
      final key = readAny();
      map[key] = readAny();
    }
    return map;
  }

  dynamic readAny() {
    final type = DataType.fromCode(readUint8());
    final flag = readUint8();
    if (flag == 0x01) return null;
    switch (type) {
      case DataType.int_:
        return readInt32();
      case DataType.long:
        return readInt64();
      case DataType.double_:
        return readFloat64();
      case DataType.string:
        return readBareString();
      case DataType.boolean:
        return readUint8() == 1;
      case DataType.uuid:
        return UuidValue.fromByteList(readBytes(16));
      case DataType.binary:
        return readBytes(readInt32());
      case DataType.bigInt:
        final length = readInt32();
        return _decodeBigInt(readBytes(length));
      case DataType.bigDecimal:
        final scale = readInt32();
        final length = readInt32();
        return GDecimal(scale, _decodeBigInt(readBytes(length)));
      case DataType.duration:
        final seconds = readInt64();
        final nanos = readInt32();
        return Duration(seconds: seconds, microseconds: nanos ~/ 1000);
      case DataType.dateTime:
        final year = readInt32();
        final month = readUint8();
        final day = readUint8();
        final nanos = _readBigInt64();
        final offsetSeconds = readInt32();
        final hour = (nanos ~/ BigInt.from(3600000000000)).toInt();
        var remaining = nanos.remainder(BigInt.from(3600000000000));
        final minute = (remaining ~/ BigInt.from(60000000000)).toInt();
        remaining = remaining.remainder(BigInt.from(60000000000));
        final second = (remaining ~/ BigInt.from(1000000000)).toInt();
        remaining = remaining.remainder(BigInt.from(1000000000));
        final millisecond = (remaining ~/ BigInt.from(1000000)).toInt();
        remaining = remaining.remainder(BigInt.from(1000000));
        final microsecond = (remaining ~/ BigInt.from(1000)).toInt();
        return DateTime.utc(
          year,
          month,
          day,
          hour,
          minute,
          second,
          millisecond,
          microsecond,
        ).subtract(Duration(seconds: offsetSeconds));
      case DataType.map:
        return readBareMap();
      default:
        throw StateError('Unsupported test type: $type');
    }
  }

  BigInt _readBigInt64() {
    BigInt value = BigInt.zero;
    for (var i = 0; i < 8; i++) {
      value = (value << 8) | BigInt.from(bytes[offset + i]);
    }
    offset += 8;
    if ((bytes[offset - 8] & 0x80) != 0) {
      value -= BigInt.one << 64;
    }
    return value;
  }

  BigInt _decodeBigInt(Uint8List valueBytes) {
    if (valueBytes.isEmpty) return BigInt.zero;
    BigInt value = BigInt.zero;
    for (final byte in valueBytes) {
      value = (value << 8) | BigInt.from(byte);
    }
    if ((valueBytes.first & 0x80) != 0) {
      value -= BigInt.one << (valueBytes.length * 8);
    }
    return value;
  }
}
