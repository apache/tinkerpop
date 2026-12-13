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

import 'dart:typed_data';

import 'package:gremlin_dart/gremlin_dart.dart';
import 'package:test/test.dart';
import 'package:uuid/uuid.dart';

import 'render_corpus_test.dart' show ExclusionRow, parseExclusions, readTsv;

// Token and strategy parity: java-tokens.txt and java-strategies.txt list the
// grammar tokens, grammar rules and registered strategies of the Java API
// (JavaTokenListTest in src/test/java keeps them current). This test maps each
// entry to its Dart counterpart or finds it in exclusions.tsv, in the rows
// whose class is not one of java-overloads.tsv.

const _resources = 'src/test/resources';

final _g = GraphTraversalSource(Graph(), TraversalStrategies());
final _t = _g.V();

/// Token enum constants of java-tokens.txt and the Dart token that renders
/// each, checked by its rendering (`Class.name`).
final Map<String, Object> enumTokens = {
  'Barrier\tnormSack': barrier.normSack,
  'Cardinality\tlist': cardinality.list,
  'Cardinality\tset': cardinality.set_,
  'Cardinality\tsingle': cardinality.single,
  'Column\tkeys': column.keys,
  'Column\tvalues': column.values,
  'DT\tday': dt.day,
  'DT\thour': dt.hour,
  'DT\tminute': dt.minute,
  'DT\tsecond': dt.second,
  'Direction\tBOTH': direction.both,
  'Direction\tIN': direction.in_,
  'Direction\tOUT': direction.out,
  'GType\tBIGDECIMAL': gtype.BIGDECIMAL,
  'GType\tBIGINT': gtype.BIGINT,
  'GType\tBINARY': gtype.BINARY,
  'GType\tBOOLEAN': gtype.BOOLEAN,
  'GType\tBYTE': gtype.BYTE,
  'GType\tCHAR': gtype.CHAR,
  'GType\tDATETIME': gtype.DATETIME,
  'GType\tDOUBLE': gtype.DOUBLE,
  'GType\tDURATION': gtype.DURATION,
  'GType\tEDGE': gtype.EDGE,
  'GType\tFLOAT': gtype.FLOAT,
  'GType\tGRAPH': gtype.GRAPH,
  'GType\tINT': gtype.INT,
  'GType\tLIST': gtype.LIST,
  'GType\tLONG': gtype.LONG,
  'GType\tMAP': gtype.MAP,
  'GType\tNULL': gtype.NULL,
  'GType\tPATH': gtype.PATH,
  'GType\tPROPERTY': gtype.PROPERTY,
  'GType\tSET': gtype.SET,
  'GType\tSHORT': gtype.SHORT,
  'GType\tSTRING': gtype.STRING,
  'GType\tTREE': gtype.TREE,
  'GType\tUUID': gtype.UUID,
  'GType\tVERTEX': gtype.VERTEX,
  'GType\tVPROPERTY': gtype.VPROPERTY,
  'Merge\tinV': merge.inV,
  'Merge\tonCreate': merge.onCreate,
  'Merge\tonMatch': merge.onMatch,
  'Merge\toutV': merge.outV,
  'Operator\taddAll': operator_.addAll,
  'Operator\tand': operator_.and_,
  'Operator\tassign': operator_.assign,
  'Operator\tdiv': operator_.div,
  'Operator\tmax': operator_.max,
  'Operator\tmin': operator_.min,
  'Operator\tminus': operator_.minus,
  'Operator\tmult': operator_.mult,
  'Operator\tor': operator_.or_,
  'Operator\tsum': operator_.sum,
  'Operator\tsumLong': operator_.sumLong,
  'Order\tasc': order.asc,
  'Order\tdesc': order.desc,
  'Order\tshuffle': order.shuffle,
  'Pick\tany': pick.any,
  'Pick\tnone': pick.none,
  'Pick\tunproductive': pick.unproductive,
  'Pop\tall': pop.all,
  'Pop\tfirst': pop.first,
  'Pop\tlast': pop.last,
  'Pop\tmixed': pop.mixed,
  'Scope\tglobal': scope.global,
  'Scope\tlocal': scope.local,
  'T\tid': t.id,
  'T\tkey': t.key,
  'T\tlabel': t.label,
  'T\tvalue': t.value,
};

/// Public static String fields of java-tokens.txt and the Dart constant of
/// each, checked against the Java value.
final Map<String, String> stringTokens = {
  'IO\tgraphml': IO.graphml,
  'IO\tgraphson': IO.graphson,
  'IO\tgryo': IO.gryo,
  'IO\treader': IO.reader,
  'IO\twriter': IO.writer,
  'WithOptions\tindexer': withOptions.indexer,
  'WithOptions\ttokens': withOptions.tokens,
};

/// Grammar rules of java-tokens.txt and the Dart API that writes each: the
/// step, source or terminal method, predicate, token or Dart type. The
/// analyzer checks that each counterpart exists.
final Map<String, Object> grammarRules = {
  'GremlinParser\tbinaryLiteral': Uint8List,
  'GremlinParser\tbooleanArgument': bool,
  'GremlinParser\tbooleanLiteral': bool,
  'GremlinParser\tchainedTraversal': GraphTraversal,
  'GremlinParser\tcharacterLiteral': GChar,
  'GremlinParser\tclassType': Type,
  'GremlinParser\tclassTypeExpr': Type,
  'GremlinParser\tclassTypeList': Type,
  'GremlinParser\tconfiguration': TraversalStrategy,
  'GremlinParser\tdateArgument': DateTime,
  'GremlinParser\tdateLiteral': DateTime,
  'GremlinParser\tfloatLiteral': double,
  'GremlinParser\tgenericArgument': Object,
  'GremlinParser\tgenericArgumentVarargs': Object,
  'GremlinParser\tgenericCollectionLiteral': List,
  'GremlinParser\tgenericLiteral': Object,
  'GremlinParser\tgenericLiteralExpr': Object,
  'GremlinParser\tgenericLiteralVarargs': Object,
  'GremlinParser\tgenericMapArgument': Map,
  'GremlinParser\tgenericMapLiteral': Map,
  'GremlinParser\tgenericMapNullableArgument': Map,
  'GremlinParser\tgenericMapNullableLiteral': Map,
  'GremlinParser\tgenericSetLiteral': Set,
  'GremlinParser\tinfLiteral': double.infinity,
  'GremlinParser\tintegerArgument': int,
  'GremlinParser\tintegerLiteral': int,
  'GremlinParser\tioOptionsConstants_graphml': IO.graphml,
  'GremlinParser\tioOptionsConstants_graphson': IO.graphson,
  'GremlinParser\tioOptionsConstants_gryo': IO.gryo,
  'GremlinParser\tioOptionsConstants_reader': IO.reader,
  'GremlinParser\tioOptionsConstants_writer': IO.writer,
  'GremlinParser\tioOptionsKeys': IO,
  'GremlinParser\tioOptionsStringConstant': IO,
  'GremlinParser\tioOptionsValues': IO,
  'GremlinParser\tmapEntry': MapEntry,
  'GremlinParser\tmapKey': Object,
  'GremlinParser\tnakedKey': String,
  'GremlinParser\tnanLiteral': double.nan,
  'GremlinParser\tnestedTraversal': Anon,
  'GremlinParser\tnestedTraversalExpr': Anon,
  'GremlinParser\tnestedTraversalList': Anon,
  'GremlinParser\tnullLiteral': Null,
  'GremlinParser\tnullableGenericLiteralMap': Map,
  'GremlinParser\tnumericLiteral': num,
  'GremlinParser\tquery': GraphTraversal,
  'GremlinParser\tqueryList': GraphTraversal,
  'GremlinParser\trootTraversal': GraphTraversal,
  'GremlinParser\tstringArgument': String,
  'GremlinParser\tstringArgumentVarargs': String,
  'GremlinParser\tstringLiteral': String,
  'GremlinParser\tstringLiteralVarargs': String,
  'GremlinParser\tstringNullableArgument': String,
  'GremlinParser\tstringNullableArgumentVarargs': String,
  'GremlinParser\tstringNullableLiteral': String,
  'GremlinParser\tstringNullableLiteralVarargs': String,
  'GremlinParser\tterminatedTraversal': Traversal,
  'GremlinParser\ttransactionPart': Transaction,
  'GremlinParser\ttraversalBarrier': barrier,
  'GremlinParser\ttraversalBiFunction': operator_,
  'GremlinParser\ttraversalCardinality': cardinality,
  'GremlinParser\ttraversalColumn': column,
  'GremlinParser\ttraversalComparator': order,
  'GremlinParser\ttraversalDT': dt,
  'GremlinParser\ttraversalDirection': direction,
  'GremlinParser\ttraversalDirectionLong': direction,
  'GremlinParser\ttraversalDirectionShort': direction,
  'GremlinParser\ttraversalFunction': (t, column),
  'GremlinParser\ttraversalGType': gtype,
  'GremlinParser\ttraversalMerge': merge,
  'GremlinParser\ttraversalMethod': GraphTraversal,
  'GremlinParser\ttraversalMethod_E': _t.E,
  'GremlinParser\ttraversalMethod_V': _t.V,
  'GremlinParser\ttraversalMethod_addE': _t.addE,
  'GremlinParser\ttraversalMethod_addV': _t.addV,
  'GremlinParser\ttraversalMethod_aggregate': _t.aggregate,
  'GremlinParser\ttraversalMethod_all': _t.all,
  'GremlinParser\ttraversalMethod_and': _t.and_,
  'GremlinParser\ttraversalMethod_any': _t.any,
  'GremlinParser\ttraversalMethod_as': _t.as_,
  'GremlinParser\ttraversalMethod_asBool': _t.asBool,
  'GremlinParser\ttraversalMethod_asDate': _t.asDate,
  'GremlinParser\ttraversalMethod_asNumber': _t.asNumber,
  'GremlinParser\ttraversalMethod_asString': _t.asString,
  'GremlinParser\ttraversalMethod_barrier': _t.barrier,
  'GremlinParser\ttraversalMethod_both': _t.both,
  'GremlinParser\ttraversalMethod_bothE': _t.bothE,
  'GremlinParser\ttraversalMethod_bothV': _t.bothV,
  'GremlinParser\ttraversalMethod_branch': _t.branch,
  'GremlinParser\ttraversalMethod_by': _t.by,
  'GremlinParser\ttraversalMethod_call': _t.call,
  'GremlinParser\ttraversalMethod_cap': _t.cap,
  'GremlinParser\ttraversalMethod_choose': _t.choose,
  'GremlinParser\ttraversalMethod_coalesce': _t.coalesce,
  'GremlinParser\ttraversalMethod_coin': _t.coin,
  'GremlinParser\ttraversalMethod_combine': _t.combine,
  'GremlinParser\ttraversalMethod_concat': _t.concat,
  'GremlinParser\ttraversalMethod_conjoin': _t.conjoin,
  'GremlinParser\ttraversalMethod_connectedComponent': _t.connectedComponent,
  'GremlinParser\ttraversalMethod_constant': _t.constant,
  'GremlinParser\ttraversalMethod_count': _t.count,
  'GremlinParser\ttraversalMethod_cyclicPath': _t.cyclicPath,
  'GremlinParser\ttraversalMethod_dateAdd': _t.dateAdd,
  'GremlinParser\ttraversalMethod_dateDiff': _t.dateDiff,
  'GremlinParser\ttraversalMethod_dedup': _t.dedup,
  'GremlinParser\ttraversalMethod_difference': _t.difference,
  'GremlinParser\ttraversalMethod_discard': _t.discard,
  'GremlinParser\ttraversalMethod_disjunct': _t.disjunct,
  'GremlinParser\ttraversalMethod_drop': _t.drop,
  'GremlinParser\ttraversalMethod_element': _t.element,
  'GremlinParser\ttraversalMethod_elementMap': _t.elementMap,
  'GremlinParser\ttraversalMethod_emit': _t.emit,
  'GremlinParser\ttraversalMethod_fail': _t.fail,
  'GremlinParser\ttraversalMethod_filter': _t.filter,
  'GremlinParser\ttraversalMethod_flatMap': _t.flatMap,
  'GremlinParser\ttraversalMethod_fold': _t.fold,
  'GremlinParser\ttraversalMethod_format': _t.format_,
  'GremlinParser\ttraversalMethod_from': _t.from_,
  'GremlinParser\ttraversalMethod_group': _t.group,
  'GremlinParser\ttraversalMethod_groupCount': _t.groupCount,
  'GremlinParser\ttraversalMethod_has': _t.has,
  'GremlinParser\ttraversalMethod_hasId': _t.hasId,
  'GremlinParser\ttraversalMethod_hasKey': _t.hasKey,
  'GremlinParser\ttraversalMethod_hasLabel': _t.hasLabel,
  'GremlinParser\ttraversalMethod_hasNot': _t.hasNot,
  'GremlinParser\ttraversalMethod_hasValue': _t.hasValue,
  'GremlinParser\ttraversalMethod_id': _t.id,
  'GremlinParser\ttraversalMethod_identity': _t.identity,
  'GremlinParser\ttraversalMethod_in': _t.in_,
  'GremlinParser\ttraversalMethod_inE': _t.inE,
  'GremlinParser\ttraversalMethod_inV': _t.inV,
  'GremlinParser\ttraversalMethod_index': _t.index,
  'GremlinParser\ttraversalMethod_inject': _t.inject,
  'GremlinParser\ttraversalMethod_intersect': _t.intersect,
  'GremlinParser\ttraversalMethod_is': _t.is_,
  'GremlinParser\ttraversalMethod_key': _t.key_,
  'GremlinParser\ttraversalMethod_lTrim': _t.lTrim,
  'GremlinParser\ttraversalMethod_label': _t.label,
  'GremlinParser\ttraversalMethod_length': _t.length_,
  'GremlinParser\ttraversalMethod_limit': _t.limit,
  'GremlinParser\ttraversalMethod_local': _t.local,
  'GremlinParser\ttraversalMethod_loops': _t.loops,
  'GremlinParser\ttraversalMethod_map': _t.map_,
  'GremlinParser\ttraversalMethod_match': _t.match_,
  'GremlinParser\ttraversalMethod_math': _t.math_,
  'GremlinParser\ttraversalMethod_max': _t.max,
  'GremlinParser\ttraversalMethod_mean': _t.mean,
  'GremlinParser\ttraversalMethod_merge': _t.merge_,
  'GremlinParser\ttraversalMethod_mergeE': _t.mergeE,
  'GremlinParser\ttraversalMethod_mergeV': _t.mergeV,
  'GremlinParser\ttraversalMethod_min': _t.min,
  'GremlinParser\ttraversalMethod_none': _t.none,
  'GremlinParser\ttraversalMethod_not': _t.not_,
  'GremlinParser\ttraversalMethod_option': _t.option,
  'GremlinParser\ttraversalMethod_optional': _t.optional,
  'GremlinParser\ttraversalMethod_or': _t.or_,
  'GremlinParser\ttraversalMethod_order': _t.order,
  'GremlinParser\ttraversalMethod_otherV': _t.otherV,
  'GremlinParser\ttraversalMethod_out': _t.out,
  'GremlinParser\ttraversalMethod_outE': _t.outE,
  'GremlinParser\ttraversalMethod_outV': _t.outV,
  'GremlinParser\ttraversalMethod_pageRank': _t.pageRank,
  'GremlinParser\ttraversalMethod_path': _t.path,
  'GremlinParser\ttraversalMethod_peerPressure': _t.peerPressure,
  'GremlinParser\ttraversalMethod_product': _t.product,
  'GremlinParser\ttraversalMethod_profile': _t.profile,
  'GremlinParser\ttraversalMethod_project': _t.project,
  'GremlinParser\ttraversalMethod_properties': _t.properties,
  'GremlinParser\ttraversalMethod_property': _t.property,
  'GremlinParser\ttraversalMethod_propertyMap': _t.propertyMap,
  'GremlinParser\ttraversalMethod_rTrim': _t.rTrim,
  'GremlinParser\ttraversalMethod_range': _t.range,
  'GremlinParser\ttraversalMethod_read': _t.read,
  'GremlinParser\ttraversalMethod_repeat': _t.repeat,
  'GremlinParser\ttraversalMethod_replace': _t.replace,
  'GremlinParser\ttraversalMethod_reverse': _t.reverse,
  'GremlinParser\ttraversalMethod_sack': _t.sack,
  'GremlinParser\ttraversalMethod_sample': _t.sample,
  'GremlinParser\ttraversalMethod_select': _t.select,
  'GremlinParser\ttraversalMethod_shortestPath': _t.shortestPath,
  'GremlinParser\ttraversalMethod_sideEffect': _t.sideEffect,
  'GremlinParser\ttraversalMethod_simplePath': _t.simplePath,
  'GremlinParser\ttraversalMethod_skip': _t.skip,
  'GremlinParser\ttraversalMethod_split': _t.split,
  'GremlinParser\ttraversalMethod_subgraph': _t.subgraph,
  'GremlinParser\ttraversalMethod_substring': _t.substring,
  'GremlinParser\ttraversalMethod_sum': _t.sum,
  'GremlinParser\ttraversalMethod_tail': _t.tail,
  'GremlinParser\ttraversalMethod_timeLimit': _t.timeLimit,
  'GremlinParser\ttraversalMethod_times': _t.times,
  'GremlinParser\ttraversalMethod_to': _t.to,
  'GremlinParser\ttraversalMethod_toE': _t.toE,
  'GremlinParser\ttraversalMethod_toLower': _t.toLower,
  'GremlinParser\ttraversalMethod_toUpper': _t.toUpper,
  'GremlinParser\ttraversalMethod_toV': _t.toV,
  'GremlinParser\ttraversalMethod_tree': _t.tree,
  'GremlinParser\ttraversalMethod_trim': _t.trim,
  'GremlinParser\ttraversalMethod_unfold': _t.unfold,
  'GremlinParser\ttraversalMethod_union': _t.union,
  'GremlinParser\ttraversalMethod_until': _t.until,
  'GremlinParser\ttraversalMethod_value': _t.value_,
  'GremlinParser\ttraversalMethod_valueMap': _t.valueMap,
  'GremlinParser\ttraversalMethod_values': _t.values,
  'GremlinParser\ttraversalMethod_where': _t.where,
  'GremlinParser\ttraversalMethod_with': _t.with_,
  'GremlinParser\ttraversalMethod_write': _t.write,
  'GremlinParser\ttraversalOperator': operator_,
  'GremlinParser\ttraversalOrder': order,
  'GremlinParser\ttraversalPick': pick,
  'GremlinParser\ttraversalPop': pop,
  'GremlinParser\ttraversalPredicate': P,
  'GremlinParser\ttraversalPredicate_between': P.between,
  'GremlinParser\ttraversalPredicate_containing': TextP.containing,
  'GremlinParser\ttraversalPredicate_endingWith': TextP.endingWith,
  'GremlinParser\ttraversalPredicate_eq': P.eq,
  'GremlinParser\ttraversalPredicate_gt': P.gt,
  'GremlinParser\ttraversalPredicate_gte': P.gte,
  'GremlinParser\ttraversalPredicate_inside': P.inside,
  'GremlinParser\ttraversalPredicate_lt': P.lt,
  'GremlinParser\ttraversalPredicate_lte': P.lte,
  'GremlinParser\ttraversalPredicate_neq': P.neq,
  'GremlinParser\ttraversalPredicate_not': P.not_,
  'GremlinParser\ttraversalPredicate_notContaining': TextP.notContaining,
  'GremlinParser\ttraversalPredicate_notEndingWith': TextP.notEndingWith,
  'GremlinParser\ttraversalPredicate_notRegex': TextP.notRegex,
  'GremlinParser\ttraversalPredicate_notStartingWith': TextP.notStartingWith,
  'GremlinParser\ttraversalPredicate_outside': P.outside,
  'GremlinParser\ttraversalPredicate_regex': TextP.regex,
  'GremlinParser\ttraversalPredicate_startingWith': TextP.startingWith,
  'GremlinParser\ttraversalPredicate_typeOf': P.typeOf,
  'GremlinParser\ttraversalPredicate_within': P.within,
  'GremlinParser\ttraversalPredicate_without': P.without,
  'GremlinParser\ttraversalSackMethod': barrier,
  'GremlinParser\ttraversalScope': scope,
  'GremlinParser\ttraversalSource': GraphTraversalSource,
  'GremlinParser\ttraversalSourceSelfMethod': GraphTraversalSource,
  'GremlinParser\ttraversalSourceSelfMethod_with': _g.with_,
  'GremlinParser\ttraversalSourceSelfMethod_withBulk': _g.withBulk,
  'GremlinParser\ttraversalSourceSelfMethod_withPath': _g.withPath,
  'GremlinParser\ttraversalSourceSelfMethod_withSack': _g.withSack,
  'GremlinParser\ttraversalSourceSelfMethod_withSideEffect': _g.withSideEffect,
  'GremlinParser\ttraversalSourceSelfMethod_withStrategies': _g.withStrategies,
  'GremlinParser\ttraversalSourceSelfMethod_withoutStrategies':
      _g.withoutStrategies,
  'GremlinParser\ttraversalSourceSpawnMethod': GraphTraversalSource,
  'GremlinParser\ttraversalSourceSpawnMethod_E': _g.E,
  'GremlinParser\ttraversalSourceSpawnMethod_V': _g.V,
  'GremlinParser\ttraversalSourceSpawnMethod_addE': _g.addE,
  'GremlinParser\ttraversalSourceSpawnMethod_addV': _g.addV,
  'GremlinParser\ttraversalSourceSpawnMethod_call': _g.call,
  'GremlinParser\ttraversalSourceSpawnMethod_inject': _g.inject,
  'GremlinParser\ttraversalSourceSpawnMethod_io': _g.io,
  'GremlinParser\ttraversalSourceSpawnMethod_mergeE': _g.mergeE,
  'GremlinParser\ttraversalSourceSpawnMethod_mergeV': _g.mergeV,
  'GremlinParser\ttraversalSourceSpawnMethod_union': _g.union,
  'GremlinParser\ttraversalStrategy': TraversalStrategy,
  'GremlinParser\ttraversalStrategyExpr': TraversalStrategy,
  'GremlinParser\ttraversalStrategyVarargs': TraversalStrategy,
  'GremlinParser\ttraversalT': t,
  'GremlinParser\ttraversalTLong': t,
  'GremlinParser\ttraversalTShort': t,
  'GremlinParser\ttraversalTerminalMethod': Traversal,
  'GremlinParser\ttraversalTerminalMethod_iterate': _t.iterate,
  'GremlinParser\ttraversalTerminalMethod_next': _t.next,
  'GremlinParser\ttraversalTerminalMethod_toList': _t.toList,
  'GremlinParser\tuuidLiteral': UuidValue,
  'GremlinParser\twithOptionKeys': withOptions,
  'GremlinParser\twithOptionsConstants_all': withOptions.all,
  'GremlinParser\twithOptionsConstants_ids': withOptions.ids,
  'GremlinParser\twithOptionsConstants_indexer': withOptions.indexer,
  'GremlinParser\twithOptionsConstants_keys': withOptions.keys,
  'GremlinParser\twithOptionsConstants_labels': withOptions.labels,
  'GremlinParser\twithOptionsConstants_list': withOptions.list,
  'GremlinParser\twithOptionsConstants_map': withOptions.map,
  'GremlinParser\twithOptionsConstants_none': withOptions.none,
  'GremlinParser\twithOptionsConstants_tokens': withOptions.tokens,
  'GremlinParser\twithOptionsConstants_values': withOptions.values,
  'GremlinParser\twithOptionsStringConstant': withOptions,
  'GremlinParser\twithOptionsValues': withOptions,
};

/// Registered strategy names of java-strategies.txt and the Dart strategy of
/// each, checked by its strategyName.
final Map<String, TraversalStrategy Function()> strategies = {
  'TraversalStrategies\tAdjacentToIncidentStrategy': () =>
      AdjacentToIncidentStrategy(),
  'TraversalStrategies\tByModulatorOptimizationStrategy': () =>
      ByModulatorOptimizationStrategy(),
  'TraversalStrategies\tComputerFinalizationStrategy': () =>
      ComputerFinalizationStrategy(),
  'TraversalStrategies\tComputerVerificationStrategy': () =>
      ComputerVerificationStrategy(),
  'TraversalStrategies\tConnectiveStrategy': () => ConnectiveStrategy(),
  'TraversalStrategies\tCountStrategy': () => CountStrategy(),
  'TraversalStrategies\tEarlyLimitStrategy': () => EarlyLimitStrategy(),
  'TraversalStrategies\tEdgeLabelVerificationStrategy': () =>
      EdgeLabelVerificationStrategy(),
  'TraversalStrategies\tElementIdStrategy': () => ElementIdStrategy(),
  'TraversalStrategies\tFilterRankingStrategy': () => FilterRankingStrategy(),
  'TraversalStrategies\tGraphFilterStrategy': () => GraphFilterStrategy(),
  'TraversalStrategies\tHaltedTraverserStrategy': () =>
      HaltedTraverserStrategy(),
  'TraversalStrategies\tIdentityRemovalStrategy': () =>
      IdentityRemovalStrategy(),
  'TraversalStrategies\tIncidentToAdjacentStrategy': () =>
      IncidentToAdjacentStrategy(),
  'TraversalStrategies\tInlineFilterStrategy': () => InlineFilterStrategy(),
  'TraversalStrategies\tLambdaRestrictionStrategy': () =>
      LambdaRestrictionStrategy(),
  'TraversalStrategies\tLazyBarrierStrategy': () => LazyBarrierStrategy(),
  'TraversalStrategies\tMatchAlgorithmStrategy': () => MatchAlgorithmStrategy(),
  'TraversalStrategies\tMatchPredicateStrategy': () => MatchPredicateStrategy(),
  'TraversalStrategies\tMessagePassingReductionStrategy': () =>
      MessagePassingReductionStrategy(),
  'TraversalStrategies\tOptionsStrategy': () => OptionsStrategy(),
  'TraversalStrategies\tOrderLimitStrategy': () => OrderLimitStrategy(),
  'TraversalStrategies\tPartitionStrategy': () => PartitionStrategy(),
  'TraversalStrategies\tPathProcessorStrategy': () => PathProcessorStrategy(),
  'TraversalStrategies\tPathRetractionStrategy': () => PathRetractionStrategy(),
  'TraversalStrategies\tProductiveByStrategy': () => ProductiveByStrategy(),
  'TraversalStrategies\tProfileStrategy': () => ProfileStrategy(),
  'TraversalStrategies\tReadOnlyStrategy': () => ReadOnlyStrategy(),
  'TraversalStrategies\tReferenceElementStrategy': () =>
      ReferenceElementStrategy(),
  'TraversalStrategies\tRepeatUnrollStrategy': () => RepeatUnrollStrategy(),
  'TraversalStrategies\tReservedKeysVerificationStrategy': () =>
      ReservedKeysVerificationStrategy(),
  'TraversalStrategies\tSeedStrategy': () => SeedStrategy(seed: 1),
  'TraversalStrategies\tStandardVerificationStrategy': () =>
      StandardVerificationStrategy(),
  'TraversalStrategies\tSubgraphStrategy': () => SubgraphStrategy(),
  'TraversalStrategies\tVertexProgramRestrictionStrategy': () =>
      VertexProgramRestrictionStrategy(),
  'TraversalStrategies\tVertexProgramStrategy': () => VertexProgramStrategy(),
};

/// Strategy fields of java-strategies.txt and a Dart strategy built with the
/// constructor's named parameter of that name, checked by its configuration.
final Map<String, TraversalStrategy Function()> strategyFields = {
  'HaltedTraverserStrategy\thaltedTraverserFactory': () =>
      HaltedTraverserStrategy(haltedTraverserFactory: 'a'),
  'PartitionStrategy\tincludeMetaProperties': () =>
      PartitionStrategy(includeMetaProperties: true),
  'PartitionStrategy\tpartitionKey': () => PartitionStrategy(partitionKey: 'a'),
  'PartitionStrategy\treadPartitions': () =>
      PartitionStrategy(readPartitions: ['a']),
  'PartitionStrategy\twritePartition': () =>
      PartitionStrategy(writePartition: 'a'),
  'ReservedKeysVerificationStrategy\tkeys': () =>
      ReservedKeysVerificationStrategy(keys: ['a']),
  'SeedStrategy\tseed': () => SeedStrategy(seed: 1),
  'SubgraphStrategy\tcheckAdjacentVertices': () =>
      SubgraphStrategy(checkAdjacentVertices: true),
  'SubgraphStrategy\tedges': () => SubgraphStrategy(edges: Anon.out()),
  'SubgraphStrategy\tvertexProperties': () =>
      SubgraphStrategy(vertexProperties: Anon.out()),
  'SubgraphStrategy\tvertices': () => SubgraphStrategy(vertices: Anon.out()),
  'VertexProgramStrategy\tedges': () =>
      VertexProgramStrategy(edges: Anon.outE()),
  'VertexProgramStrategy\tgraphComputer': () =>
      VertexProgramStrategy(graphComputer: 'a'),
  'VertexProgramStrategy\tpersist': () =>
      VertexProgramStrategy(persist: 'VERTEX_PROPERTIES'),
  'VertexProgramStrategy\tresult': () => VertexProgramStrategy(result: 'NEW'),
  'VertexProgramStrategy\tvertices': () =>
      VertexProgramStrategy(vertices: Anon.out()),
  'VertexProgramStrategy\tworkers': () => VertexProgramStrategy(workers: 2),
};

/// Entries of [listed] (`class<TAB>name` keys) with no mapping and no
/// exclusion, with both, or excluded twice; and mappings or exclusions that
/// name no listed entry.
List<String> parityProblems(
  List<String> listed,
  Set<String> mapped,
  List<ExclusionRow> exclusions,
) {
  final problems = <String>[];
  final listedKeys = listed.toSet();
  final excluded = <String>{};
  for (final row in exclusions) {
    if (!excluded.add(row.key)) problems.add('excluded twice: ${row.key}');
  }
  for (final key in listed) {
    final isMapped = mapped.contains(key);
    final isExcluded = excluded.contains(key);
    if (!isMapped && !isExcluded) {
      problems.add('neither mapped nor excluded: $key');
    }
    if (isMapped && isExcluded) problems.add('both mapped and excluded: $key');
  }
  for (final key in {...mapped, ...excluded}) {
    if (!listedKeys.contains(key)) problems.add('not listed: $key');
  }
  return problems;
}

void main() {
  final tokens = readTsv('$_resources/java-tokens.txt');
  final strategyRows = readTsv('$_resources/java-strategies.txt');
  final overloadClasses = {
    for (final cols in readTsv('$_resources/java-overloads.tsv')) cols.first,
  };
  final exclusions = [
    for (final row in parseExclusions(readTsv('$_resources/exclusions.tsv')))
      if (!overloadClasses.contains(row.javaClass)) row,
  ];
  final listed = [
    for (final cols in [...tokens, ...strategyRows]) '${cols[0]}\t${cols[1]}',
  ];
  final mapped = {
    ...enumTokens.keys,
    ...stringTokens.keys,
    ...grammarRules.keys,
    ...strategies.keys,
    ...strategyFields.keys,
  };

  test('every token and strategy entry is mapped or excluded once', () {
    expect(listed, isNotEmpty);
    expect(parityProblems(listed, mapped, exclusions), isEmpty);
  });

  test('each token enum constant maps to the Dart token that renders it', () {
    for (final entry in enumTokens.entries) {
      expect('${entry.value}', entry.key.replaceFirst('\t', '.'));
    }
  });

  test('each String field maps to a Dart constant with the Java value', () {
    for (final cols in tokens) {
      final key = '${cols[0]}\t${cols[1]}';
      if (cols.length == 3 && stringTokens.containsKey(key)) {
        expect(stringTokens[key], cols[2], reason: key);
      }
    }
  });

  test('each strategy name maps to the Dart strategy of that name', () {
    for (final entry in strategies.entries) {
      expect(entry.value().strategyName, entry.key.split('\t')[1]);
    }
  });

  test('each strategy field maps to a named constructor parameter', () {
    for (final entry in strategyFields.entries) {
      final [name, field] = entry.key.split('\t');
      final strategy = entry.value();
      expect(strategy.strategyName, name);
      expect(strategy.configuration, contains(field), reason: entry.key);
    }
  });

  test('the check rejects a missing, doubled or unlisted entry', () {
    ExclusionRow excluded(String key) =>
        ExclusionRow('T', key, 'temporary', 'A6a');
    const listed = ['T\tid', 'T\tkey'];
    expect(parityProblems(listed, {'T\tid'}, [excluded('key')]), isEmpty);
    expect(parityProblems(listed, {'T\tid'}, []), [
      'neither mapped nor excluded: T\tkey',
    ]);
    expect(parityProblems(listed, {'T\tid', 'T\tkey'}, [excluded('key')]), [
      'both mapped and excluded: T\tkey',
    ]);
    expect(parityProblems(listed, {'T\tid', 'T\tlabel'}, [excluded('key')]), [
      'not listed: T\tlabel',
    ]);
  });
}
