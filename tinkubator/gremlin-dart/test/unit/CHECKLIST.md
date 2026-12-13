<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Unit test checklist

Each row is a behavior the unit tests must cover, with the file and the top-level `group` that covers it. Run one row
with `dart test <file> --name '<group>'`.

| Behavior | File | Group |
|---|---|---|
| Every strategy class renders its configuration | `strategy_rendering_test.dart` | `every strategy class renders its configuration` |
| Every token enum has an equality and a GremlinLang rendering test | `token_rendering_test.dart` | `every token enum has an equality and a GremlinLang rendering test` |
| Every predicate family has an equality and a GremlinLang rendering test | `token_rendering_test.dart` | `every predicate family has an equality and a GremlinLang rendering test` |
| Vertex, Edge, VertexProperty, Property and Path test equality, hashCode and path access | `structure_test.dart` | `Vertex, Edge, VertexProperty, Property and Path test equality, hashCode and path access` |
| ResultSet tests streaming, bulking and error completion | `result_set_test.dart` | `ResultSet tests streaming, bulking and error completion` |
| RequestMessage tests every option and the parameters field | `request_message_test.dart` | `RequestMessage tests every option and the parameters field` |

The strategy row fails when a strategy class is exported without a case: its first test compares the cases with the
`*Strategy` names in `api_names.txt`.
